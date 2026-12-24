using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Runtime.Serialization;
using System.Security.Cryptography;
using System.Security.Cryptography.Pkcs;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka;

namespace Tungsten.Integration.Kafka.Native
{
    /// <summary>
    /// Publishes a message from a TotalAgility process to Kafka over the native Kafka protocol,
    /// authenticating with a client certificate from the Windows certificate store (mutual TLS).
    ///
    /// The client certificate is read from LocalMachine\My by subject name. When several valid
    /// certificates share the subject (during a renewal), the one with the latest expiry is used,
    /// so renewals need no configuration change. Broker certificates are trusted through the
    /// Windows Trusted Root store (LocalMachine\Root), where the customer's internal CA sits.
    ///
    /// Connections are reused: each TotalAgility server process keeps one producer per broker
    /// list, certificate subject and timeout (see ProducerCache). A call builds a new producer
    /// only the first time, after the certificate is renewed, or after a technical failure.
    /// The producer holds no job data; the message is passed with each call.
    ///
    /// Errors:
    ///  - returned with IsSuccess = false: problems the process can act on (missing input, no
    ///    valid certificate, unknown topic, no write access to the topic);
    ///  - thrown, so the job suspends: technical failures (broker unreachable, TLS failure,
    ///    timeout). Fix the cause and resume the job.
    /// </summary>
    public class KafkaNativePublisher
    {
        private const int DefaultTimeoutMs = 30000;
        private const int MaxTimeoutMs = 300000;

        /// <summary>
        /// Publishes MessageJson to Topic and waits for Kafka to confirm it stored the message.
        /// </summary>
        /// <param name="BootstrapServers">Broker addresses, comma-separated, e.g. "kafka1.example.nl:9093,kafka2.example.nl:9093".</param>
        /// <param name="Topic">Target topic.</param>
        /// <param name="MessageKey">Message key, e.g. a document or case ID. Empty: no key.</param>
        /// <param name="MessageJson">Message body, sent exactly as given.</param>
        /// <param name="CertSubject">Common name of the client certificate in LocalMachine\My, e.g. "totalagility-prod" (without "CN=").</param>
        /// <param name="TimeoutMs">How long to keep trying before failing, in milliseconds. 0: 30000.</param>
        public KafkaPublishResult PublishMessage(string BootstrapServers, string Topic, string MessageKey,
            string MessageJson, string CertSubject, int TimeoutMs)
        {
            return Publish(BootstrapServers, Topic, MessageKey, MessageJson, TimeoutMs, "store", () =>
            {
                if (string.IsNullOrWhiteSpace(CertSubject))
                    throw new RejectedException("CertSubject is required.");
                return new LoadedCertificate { Certificate = FindClientCertificate(CertSubject.Trim()), ChainPem = "" };
            });
        }

        /// <summary>
        /// Same as PublishMessage, with the client certificate supplied as a PFX (PKCS#12) file in
        /// Base64 and its password, instead of read from the Windows certificate store. Intended for
        /// environments where certificates cannot be installed on the TotalAgility servers, such as
        /// TotalAgility Cloud. Map both values from Secure Server Variables.
        ///
        /// The certificate and key are loaded in memory only and never written to disk, logs or
        /// error messages. Intermediate CA certificates included in the PFX are sent with the client
        /// certificate.
        ///
        /// CaCertificate sets which CA the connector trusts for the broker certificates. Empty: the
        /// Windows Trusted Root store is used. Filled: only the given CA certificate(s) are trusted,
        /// for servers where the CA cannot be installed in the Windows store, such as TotalAgility Cloud.
        /// </summary>
        /// <param name="CertificateBase64">The client certificate and private key as a PFX file, Base64-encoded.</param>
        /// <param name="CertificatePassword">The PFX password. Empty when the PFX has no password.</param>
        /// <param name="CaCertificate">Optional. CA certificate(s) that issued the broker certificates, as PEM text or a Base64-encoded .cer/.crt file. Not secret.</param>
        public KafkaPublishResult PublishMessageWithCertificate(string BootstrapServers, string Topic, string MessageKey,
            string MessageJson, string CertificateBase64, string CertificatePassword, string CaCertificate, int TimeoutMs)
        {
            return Publish(BootstrapServers, Topic, MessageKey, MessageJson, TimeoutMs, "pfx", () =>
            {
                if (string.IsNullOrWhiteSpace(CertificateBase64))
                    throw new RejectedException("CertificateBase64 is required.");
                LoadedCertificate loaded = LoadPfxCertificate(CertificateBase64, CertificatePassword);
                loaded.CaPem = NormalizeCaCertificate(CaCertificate);
                return loaded;
            });
        }

        // ============================================================
        // PUBLISH (shared by both methods)
        // ============================================================

        private KafkaPublishResult Publish(string BootstrapServers, string Topic, string MessageKey,
            string MessageJson, int TimeoutMs, string source, Func<LoadedCertificate> loadCertificate)
        {
            var result = new KafkaPublishResult
            {
                Topic = Topic ?? "",
                Partition = -1,
                Offset = -1,
                Timestamp = "",
                CertificateSubject = "",
                ErrorMessage = "",
                Timings = ""
            };
            var timings = new StageTimings();
            CachedProducer producer = null;

            try
            {
                // 1. Input checks, before anything is sent.
                if (string.IsNullOrWhiteSpace(BootstrapServers))
                    throw new RejectedException("BootstrapServers is required.");
                if (string.IsNullOrWhiteSpace(Topic))
                    throw new RejectedException("Topic is required.");
                if (string.IsNullOrWhiteSpace(MessageJson))
                    throw new RejectedException("MessageJson is required.");

                int timeout = TimeoutMs <= 0 ? DefaultTimeoutMs : Math.Min(TimeoutMs, MaxTimeoutMs);
                string brokers = BootstrapServers.Trim();

                // 2. Client certificate (checked on every call, so a renewed certificate is
                //    noticed straight away).
                timings.Start("Certificate");
                LoadedCertificate loaded = loadCertificate();
                X509Certificate2 cert = loaded.Certificate;
                result.CertificateSubject = cert.Subject;
                timings.Stop();

                // 3. Producer: the open one for these settings, or a new one.
                timings.Start("Connect");
                bool reused;
                producer = ProducerCache.Get(source, brokers, cert, loaded.ChainPem, loaded.Exported, loaded.CaPem, timeout, out reused);
                timings.Stop();
                timings.Note = reused ? "Producer=reused" : "Producer=new";

                // 4. Send and wait for Kafka's confirmation.
                timings.Start("Send");
                var message = new Message<string, string>
                {
                    Key = string.IsNullOrEmpty(MessageKey) ? null : MessageKey,
                    Value = MessageJson
                };

                DeliveryResult<string, string> delivery;
                try
                {
                    delivery = producer.Producer.ProduceAsync(Topic.Trim(), message).GetAwaiter().GetResult();
                }
                catch (ProduceException<string, string> ex) when (IsRejection(ex.Error.Code))
                {
                    throw new RejectedException(DescribeRejection(ex.Error, Topic.Trim(), cert.Subject));
                }
                timings.Stop();

                result.IsSuccess = true;
                result.Topic = delivery.Topic;
                result.Partition = delivery.Partition.Value;
                result.Offset = delivery.Offset.Value;
                result.Timestamp = delivery.Timestamp.UtcDateTime.ToString("o", CultureInfo.InvariantCulture);
            }
            catch (RejectedException ex)
            {
                timings.Stop();
                result.IsSuccess = false;
                result.ErrorMessage = ex.Message;
            }
            catch (Exception ex)
            {
                timings.Stop();
                // Start clean next time rather than keep a producer that may be in a bad state.
                if (producer != null)
                    ProducerCache.Retire(producer);
                throw Technical(ex, BootstrapServers, Topic, timings, producer);
            }
            finally
            {
                result.Timings = timings.ToString();
            }

            return result;
        }

        // ============================================================
        // CLIENT CERTIFICATE
        // ============================================================

        /// <summary>
        /// Finds the client certificate in LocalMachine\My by common name: the valid one with a
        /// private key and the latest expiry. Explains in the error why none is usable.
        /// </summary>
        private static X509Certificate2 FindClientCertificate(string subject)
        {
            string distinguishedName = subject.StartsWith("CN=", StringComparison.OrdinalIgnoreCase) ? subject : "CN=" + subject;
            DateTime now = DateTime.Now;

            List<X509Certificate2> matches;
            using (var store = new X509Store(StoreName.My, StoreLocation.LocalMachine))
            {
                store.Open(OpenFlags.ReadOnly | OpenFlags.OpenExistingOnly);
                matches = store.Certificates
                    .Find(X509FindType.FindBySubjectDistinguishedName, distinguishedName, false)
                    .Cast<X509Certificate2>()
                    .ToList();
            }

            if (matches.Count == 0)
                throw new RejectedException($"No certificate with subject {distinguishedName} was found in the Local Machine Personal store.");

            X509Certificate2 cert = matches
                .Where(c => c.HasPrivateKey && c.NotBefore <= now && c.NotAfter > now)
                .OrderByDescending(c => c.NotAfter)
                .FirstOrDefault();

            if (cert == null)
            {
                X509Certificate2 latest = matches.OrderByDescending(c => c.NotAfter).First();
                string reason;
                if (latest.NotAfter <= now)
                    reason = $"the latest one expired on {latest.NotAfter:yyyy-MM-dd}";
                else if (latest.NotBefore > now)
                    reason = $"the latest one is not valid until {latest.NotBefore:yyyy-MM-dd}";
                else
                    reason = "none of them has a private key installed";
                throw new RejectedException($"Found {matches.Count} certificate(s) with subject {distinguishedName}, but none is usable: {reason}.");
            }

            return cert;
        }

        /// <summary>
        /// Loads a client certificate and private key from a Base64 PFX (PKCS#12), entirely in .NET
        /// code: the PFX is decoded, the password checked against the PFX integrity check, and the
        /// private key decrypted and re-encrypted with a one-time password for the Kafka client.
        /// Windows key storage is never used, so this works on servers where Windows refuses to
        /// import keys (seen on TotalAgility Cloud as "Bad Data", 0x80090005). Nothing is written to
        /// disk, and neither the PFX nor the password ever appears in an error message.
        /// Intermediate CA certificates in the PFX are returned as PEM, to send with the client certificate.
        /// </summary>
        private static LoadedCertificate LoadPfxCertificate(string base64, string password)
        {
            byte[] pfx;
            try
            {
                pfx = Convert.FromBase64String(base64.Trim());
            }
            catch (FormatException)
            {
                throw new RejectedException("CertificateBase64 is not valid Base64. Supply the PFX file encoded as Base64.");
            }

            bool hasPassword = !string.IsNullOrEmpty(password);
            string details = $" (PFX size {pfx.Length} bytes; password length {(password ?? "").Length})";

            Pkcs12Info info;
            try
            {
                int consumed;
                info = Pkcs12Info.Decode(pfx, out consumed, skipCopy: false);
            }
            catch (CryptographicException)
            {
                throw new RejectedException("CertificateBase64 is not a PFX (PKCS#12) file." + details);
            }

            // Find the password that opens the PFX. Without a password, a PFX is protected either
            // with an empty password or with none at all, so try both.
            string[] candidates = hasPassword ? new[] { password } : new[] { "", null };
            string pfxPassword = null;
            bool found = false;
            if (info.IntegrityMode == Pkcs12IntegrityMode.Password)
            {
                foreach (string candidate in candidates)
                {
                    if (info.VerifyMac(candidate)) { pfxPassword = candidate; found = true; break; }
                }
                if (!found)
                    throw new RejectedException((hasPassword
                        ? "The certificate could not be opened: CertificatePassword is not correct for this PFX."
                        : "The certificate could not be opened without a password. Supply CertificatePassword if the PFX is password-protected.") + details);
            }
            else if (info.IntegrityMode == Pkcs12IntegrityMode.None)
            {
                pfxPassword = hasPassword ? password : "";
            }
            else
            {
                throw new RejectedException("This PFX is protected with a public key instead of a password, which is not supported. Export it with a password." + details);
            }

            // Read the certificates and keys.
            var certs = new List<KeyValuePair<X509Certificate2, byte[]>>();   // certificate, local key ID
            var keys = new List<KeyValuePair<Pkcs8PrivateKeyInfo, byte[]>>(); // private key, local key ID
            try
            {
                foreach (Pkcs12SafeContents safe in info.AuthenticatedSafe)
                {
                    if (safe.ConfidentialityMode == Pkcs12ConfidentialityMode.Password)
                        safe.Decrypt(pfxPassword);
                    else if (safe.ConfidentialityMode == Pkcs12ConfidentialityMode.PublicKey)
                        throw new RejectedException("This PFX is encrypted with a public key, which is not supported. Export it with a password." + details);

                    foreach (Pkcs12SafeBag bag in safe.GetBags())
                    {
                        byte[] keyId = LocalKeyId(bag);
                        var certBag = bag as Pkcs12CertBag;
                        if (certBag != null && certBag.IsX509Certificate)
                        {
                            certs.Add(new KeyValuePair<X509Certificate2, byte[]>(certBag.GetCertificate(), keyId));
                            continue;
                        }

                        var shrouded = bag as Pkcs12ShroudedKeyBag;
                        if (shrouded != null)
                        {
                            int read;
                            Pkcs8PrivateKeyInfo key = Pkcs8PrivateKeyInfo.DecryptAndDecode(
                                (pfxPassword ?? "").AsSpan(), shrouded.EncryptedPkcs8PrivateKey, out read);
                            keys.Add(new KeyValuePair<Pkcs8PrivateKeyInfo, byte[]>(key, keyId));
                            continue;
                        }

                        var plainKey = bag as Pkcs12KeyBag;
                        if (plainKey != null)
                        {
                            int read;
                            keys.Add(new KeyValuePair<Pkcs8PrivateKeyInfo, byte[]>(
                                Pkcs8PrivateKeyInfo.Decode(plainKey.Pkcs8PrivateKey, out read, skipCopy: false), keyId));
                        }
                    }
                }
            }
            catch (CryptographicException ex)
            {
                throw new RejectedException("The certificate could not be read from the PFX: " + ex.Message.Trim() + details);
            }

            if (keys.Count == 0)
                throw new RejectedException("The PFX does not contain a private key. Export the client certificate including its private key." + details);
            if (certs.Count == 0)
                throw new RejectedException("The PFX does not contain a certificate." + details);

            // The client certificate is the one paired with the key (same local key ID); otherwise
            // the only certificate, or the latest valid certificate that is not a CA.
            KeyValuePair<Pkcs8PrivateKeyInfo, byte[]> keyEntry = keys[0];
            X509Certificate2 cert = null;
            if (keyEntry.Value != null)
                cert = certs.Where(c => c.Value != null && c.Value.SequenceEqual(keyEntry.Value)).Select(c => c.Key).FirstOrDefault();
            if (cert == null)
                cert = certs.Count == 1
                    ? certs[0].Key
                    : certs.Select(c => c.Key).Where(c => !IsCa(c)).OrderByDescending(c => c.NotAfter).FirstOrDefault()
                      ?? certs[0].Key;

            DateTime now = DateTime.Now;
            if (cert.NotAfter <= now)
                throw new RejectedException($"The client certificate {cert.Subject} in the PFX expired on {cert.NotAfter:yyyy-MM-dd}.");
            if (cert.NotBefore > now)
                throw new RejectedException($"The client certificate {cert.Subject} in the PFX is not valid until {cert.NotBefore:yyyy-MM-dd}.");

            // Intermediate CA certificates (not self-signed roots) are sent with the client certificate.
            var chain = new StringBuilder();
            foreach (X509Certificate2 extra in certs.Select(c => c.Key))
            {
                if (ReferenceEquals(extra, cert)) continue;
                if (extra.SubjectName.RawData.SequenceEqual(extra.IssuerName.RawData)) continue;
                chain.Append(extra.ExportCertificatePem()).Append('\n');
            }

            // Re-encrypt the key with a one-time password for the Kafka client.
            string keyPassword = Convert.ToBase64String(RandomNumberGenerator.GetBytes(24));
            var pbe = new PbeParameters(PbeEncryptionAlgorithm.Aes256Cbc, HashAlgorithmName.SHA256, 100000);
            byte[] encryptedKey = keyEntry.Key.Encrypt(keyPassword.AsSpan(), pbe);
            string keyPem = new string(PemEncoding.Write("ENCRYPTED PRIVATE KEY", encryptedKey));

            return new LoadedCertificate
            {
                Certificate = cert,
                ChainPem = chain.ToString(),
                Exported = new ExportedCertificate { CertificatePem = cert.ExportCertificatePem(), EncryptedKeyPem = keyPem, KeyPassword = keyPassword }
            };
        }

        /// <summary>
        /// Turns the optional CaCertificate input (PEM text with one or more certificates, or a
        /// Base64-encoded DER .cer/.crt file) into PEM for the Kafka client. Empty input returns "".
        /// </summary>
        private static string NormalizeCaCertificate(string value)
        {
            if (string.IsNullOrWhiteSpace(value))
                return "";

            var collection = new X509Certificate2Collection();
            try
            {
                if (value.Contains("-----BEGIN CERTIFICATE-----"))
                    collection.ImportFromPem(value);
                else
                    collection.Import(Convert.FromBase64String(value.Trim()));
            }
            catch (Exception ex) when (ex is CryptographicException || ex is FormatException)
            {
                throw new RejectedException("CaCertificate is not a valid certificate. Supply it as PEM text or as a Base64-encoded .cer/.crt file.");
            }

            if (collection.Count == 0)
                throw new RejectedException("CaCertificate does not contain a certificate.");

            var pem = new StringBuilder();
            foreach (X509Certificate2 ca in collection)
                pem.Append(ca.ExportCertificatePem()).Append('\n');
            return pem.ToString();
        }

        /// <summary>The PKCS#9 localKeyId attribute of a PFX bag, which pairs a certificate with its key; null when absent.</summary>
        private static byte[] LocalKeyId(Pkcs12SafeBag bag)
        {
            foreach (CryptographicAttributeObject attribute in bag.Attributes)
            {
                if (attribute.Oid != null && attribute.Oid.Value == "1.2.840.113549.1.9.21" && attribute.Values.Count > 0)
                    return attribute.Values[0].RawData;
            }
            return null;
        }

        private static bool IsCa(X509Certificate2 cert)
        {
            var constraints = cert.Extensions.OfType<X509BasicConstraintsExtension>().FirstOrDefault();
            return constraints != null && constraints.CertificateAuthority;
        }

        /// <summary>
        /// Exports the certificate and its private key for librdkafka. The key is exported
        /// encrypted with a one-time password, which works under Windows' default key export
        /// policy (plain-text export is blocked even for keys marked exportable).
        /// </summary>
        internal static ExportedCertificate ExportCertificate(X509Certificate2 cert)
        {
            string keyPassword = Convert.ToBase64String(RandomNumberGenerator.GetBytes(24));
            var pbe = new PbeParameters(PbeEncryptionAlgorithm.Aes256Cbc, HashAlgorithmName.SHA256, 100000);
            string keyPem;

            try
            {
                using (AsymmetricAlgorithm key = (AsymmetricAlgorithm)cert.GetRSAPrivateKey() ?? cert.GetECDsaPrivateKey())
                {
                    if (key == null)
                        throw new RejectedException($"The private key of {cert.Subject} is not RSA or ECDSA, or cannot be read.");
                    keyPem = key.ExportEncryptedPkcs8PrivateKeyPem(keyPassword.AsSpan(), pbe);
                }
            }
            catch (CryptographicException ex)
            {
                throw new RejectedException(
                    $"The private key of {cert.Subject} could not be read ({ex.Message.Trim()}). " +
                    $"Check that the key was imported as exportable and that account {Environment.UserDomainName}\\{Environment.UserName} " +
                    "has read access to it (certlm.msc > certificate > All Tasks > Manage Private Keys).");
            }

            return new ExportedCertificate
            {
                CertificatePem = cert.ExportCertificatePem(),
                EncryptedKeyPem = keyPem,
                KeyPassword = keyPassword
            };
        }

        // ============================================================
        // ERRORS
        // ============================================================

        /// <summary>Kafka answers the process can act on, rather than technical failures.</summary>
        private static bool IsRejection(ErrorCode code)
        {
            return code == ErrorCode.TopicAuthorizationFailed
                || code == ErrorCode.UnknownTopicOrPart
                || code == ErrorCode.Local_UnknownTopic
                || code == ErrorCode.TopicException
                || code == ErrorCode.MsgSizeTooLarge
                || code == ErrorCode.InvalidMsg;
        }

        private static string DescribeRejection(Confluent.Kafka.Error error, string topic, string certSubject)
        {
            switch (error.Code)
            {
                case ErrorCode.TopicAuthorizationFailed:
                    return $"Kafka refused write access to topic {topic} for certificate {certSubject}. Ask the Kafka team to grant it.";
                case ErrorCode.UnknownTopicOrPart:
                case ErrorCode.Local_UnknownTopic:
                    return $"Topic {topic} does not exist on the cluster.";
                case ErrorCode.MsgSizeTooLarge:
                    return "The message is larger than the topic or broker allows.";
                default:
                    return $"Kafka rejected the message for topic {topic}: {error.Reason} ({error.Code}).";
            }
        }

        /// <summary>Wraps a technical failure for TotalAgility; the job suspends with this message.</summary>
        private static Exception Technical(Exception ex, string bootstrapServers, string topic, StageTimings timings, CachedProducer producer)
        {
            var message = new StringBuilder();
            message.Append("Kafka publish failed: ").Append(ex.Message.Trim());
            if (!ex.Message.Trim().EndsWith(".")) message.Append('.');
            message.Append(" Brokers: ").Append(bootstrapServers).Append(". Topic: ").Append(topic).Append('.');

            string details = producer == null ? "" : producer.Log.ToText();
            if (details.Length > 0)
                message.Append(" Recent Kafka client messages: ").Append(details);

            message.Append(" Timings: ").Append(timings);
            return new Exception(message.ToString(), ex);
        }

        // ============================================================
        // SMALL TYPES
        // ============================================================

        /// <summary>A client certificate with its private key, and any intermediate CA certificates as PEM.</summary>
        private sealed class LoadedCertificate
        {
            internal X509Certificate2 Certificate { get; set; }
            internal string ChainPem { get; set; }

            /// <summary>Certificate and key already prepared for the Kafka client (PFX path); null for the Windows store path.</summary>
            internal ExportedCertificate Exported { get; set; }

            /// <summary>CA certificate(s) to trust for the brokers, as PEM; empty to use the Windows Trusted Root store.</summary>
            internal string CaPem { get; set; }
        }

        internal sealed class ExportedCertificate
        {
            internal string CertificatePem { get; set; }
            internal string EncryptedKeyPem { get; set; }
            internal string KeyPassword { get; set; }
        }

        internal sealed class RejectedException : Exception
        {
            internal RejectedException(string message) : base(message) { }
        }

        private sealed class StageTimings
        {
            private readonly List<KeyValuePair<string, TimeSpan>> _stages = new List<KeyValuePair<string, TimeSpan>>();
            private readonly Stopwatch _watch = new Stopwatch();
            private string _current;

            /// <summary>Extra information appended to the timings, e.g. "Producer=reused".</summary>
            internal string Note { get; set; }

            internal void Start(string stage)
            {
                Stop();
                _current = stage;
                _watch.Restart();
            }

            internal void Stop()
            {
                if (_current == null) return;
                _watch.Stop();
                _stages.Add(new KeyValuePair<string, TimeSpan>(_current, _watch.Elapsed));
                _current = null;
            }

            public override string ToString()
            {
                Stop();
                var parts = _stages.Select(s =>
                    s.Key + "=" + s.Value.TotalSeconds.ToString("0.00", CultureInfo.InvariantCulture) + "s").ToList();
                if (!string.IsNullOrEmpty(Note))
                    parts.Add(Note);
                return string.Join("; ", parts);
            }
        }
    }

    // ================================================================
    // PRODUCER CACHE
    // ================================================================

    /// <summary>
    /// One open producer per broker list, certificate subject and timeout, shared by all calls in
    /// this server process (TotalAgility keeps the assembly loaded between calls). Producers are
    /// thread-safe, so parallel jobs use the same one.
    ///
    /// A producer is replaced when the certificate's thumbprint changes (renewal) or after a
    /// technical failure. A replaced producer is not closed straight away: messages other jobs
    /// sent through it may still be waiting for Kafka. It is flushed and closed once the
    /// message timeout has passed, by which time every such message has been confirmed or failed.
    /// </summary>
    internal static class ProducerCache
    {
        private static readonly ConcurrentDictionary<string, CachedProducer> Producers =
            new ConcurrentDictionary<string, CachedProducer>(StringComparer.OrdinalIgnoreCase);

        private static readonly object BuildLock = new object();

        static ProducerCache()
        {
            // Send anything still queued when the server process shuts down.
            AppDomain.CurrentDomain.ProcessExit += (_, __) =>
            {
                foreach (CachedProducer p in Producers.Values)
                    p.Close(TimeSpan.FromSeconds(5));
            };
        }

        /// <summary>Returns the open producer for these settings, building one when needed.</summary>
        internal static CachedProducer Get(string source, string brokers, X509Certificate2 cert, string chainPem,
            KafkaNativePublisher.ExportedCertificate exported, string caPem, int timeoutMs, out bool reused)
        {
            string caKey = string.IsNullOrEmpty(caPem) ? "root" : Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(caPem)));
            string key = source + "|" + brokers + "|" + cert.Subject + "|" + timeoutMs.ToString(CultureInfo.InvariantCulture) + "|" + caKey;

            CachedProducer current;
            if (Producers.TryGetValue(key, out current) && current.IsUsableFor(cert.Thumbprint))
            {
                reused = true;
                return current;
            }

            lock (BuildLock)
            {
                // Another call may have built it while this one waited.
                if (Producers.TryGetValue(key, out current) && current.IsUsableFor(cert.Thumbprint))
                {
                    reused = true;
                    return current;
                }

                CachedProducer fresh = CachedProducer.Build(key, brokers, cert, chainPem, exported, caPem, timeoutMs);
                Producers[key] = fresh;

                if (current != null)
                    RetireLater(current);

                reused = false;
                return fresh;
            }
        }

        /// <summary>Removes a producer after a technical failure, so the next call builds a new one.</summary>
        internal static void Retire(CachedProducer producer)
        {
            producer.MarkBroken();
            if (((ICollection<KeyValuePair<string, CachedProducer>>)Producers)
                .Remove(new KeyValuePair<string, CachedProducer>(producer.Key, producer)))
            {
                RetireLater(producer);
            }
        }

        private static void RetireLater(CachedProducer producer)
        {
            TimeSpan delay = TimeSpan.FromMilliseconds(producer.TimeoutMs) + TimeSpan.FromSeconds(10);
            Task.Delay(delay).ContinueWith(_ => producer.Close(TimeSpan.FromSeconds(5)), TaskScheduler.Default);
        }
    }

    /// <summary>An open producer with the settings and certificate it was built with.</summary>
    internal sealed class CachedProducer
    {
        private volatile bool _broken;
        private int _closed;

        internal string Key { get; private set; }
        internal string Thumbprint { get; private set; }
        internal int TimeoutMs { get; private set; }
        internal IProducer<string, string> Producer { get; private set; }

        /// <summary>Recent warnings and errors from librdkafka, for technical error messages.</summary>
        internal RecentLog Log { get; private set; }

        internal bool IsUsableFor(string thumbprint)
        {
            return !_broken && _closed == 0
                && string.Equals(Thumbprint, thumbprint, StringComparison.OrdinalIgnoreCase);
        }

        internal void MarkBroken()
        {
            _broken = true;
        }

        internal static CachedProducer Build(string key, string brokers, X509Certificate2 cert, string chainPem,
            KafkaNativePublisher.ExportedCertificate exported, string caPem, int timeoutMs)
        {
            if (exported == null)
                exported = KafkaNativePublisher.ExportCertificate(cert);
            var log = new RecentLog();
            var entry = new CachedProducer { Key = key, Thumbprint = cert.Thumbprint, TimeoutMs = timeoutMs, Log = log };

            var config = new ProducerConfig
            {
                BootstrapServers = brokers,
                SecurityProtocol = SecurityProtocol.Ssl,
                SslCertificatePem = string.IsNullOrEmpty(chainPem) ? exported.CertificatePem : exported.CertificatePem + "\n" + chainPem,
                SslKeyPem = exported.EncryptedKeyPem,
                SslKeyPassword = exported.KeyPassword,
                // Broker trust: the given CA certificate(s), or else the Windows Trusted Root store.
                SslCaPem = string.IsNullOrEmpty(caPem) ? null : caPem,
                SslCaCertificateStores = string.IsNullOrEmpty(caPem) ? "Root" : null,
                Acks = Acks.All,
                EnableIdempotence = true,
                MessageTimeoutMs = timeoutMs,
                SocketTimeoutMs = Math.Min(timeoutMs, 60000)
            };

            entry.Producer = new ProducerBuilder<string, string>(config)
                .SetErrorHandler((_, e) =>
                {
                    log.Add(e.Reason);
                    // A fatal error means this producer cannot be used again.
                    if (e.IsFatal)
                        entry.MarkBroken();
                })
                .SetLogHandler((_, m) => { if (m.Level <= SyslogLevel.Warning) log.Add(m.Message); })
                .Build();

            return entry;
        }

        /// <summary>Sends anything still queued, then closes the producer. Safe to call more than once.</summary>
        internal void Close(TimeSpan flushTimeout)
        {
            if (Interlocked.Exchange(ref _closed, 1) != 0)
                return;

            try
            {
                Producer.Flush(flushTimeout);
            }
            catch
            {
                // Closing must never fail a call.
            }

            try
            {
                Producer.Dispose();
            }
            catch
            {
            }
        }
    }

    /// <summary>The last few distinct warnings and errors from librdkafka, with their time.</summary>
    internal sealed class RecentLog
    {
        private const int MaxLines = 10;
        private readonly LinkedList<string> _lines = new LinkedList<string>();
        private readonly object _lock = new object();

        internal void Add(string line)
        {
            if (string.IsNullOrWhiteSpace(line)) return;
            string text = DateTime.UtcNow.ToString("HH:mm:ss", CultureInfo.InvariantCulture) + " " + line.Trim();

            lock (_lock)
            {
                if (_lines.Last != null && _lines.Last.Value.EndsWith(line.Trim(), StringComparison.Ordinal))
                    return;
                _lines.AddLast(text);
                while (_lines.Count > MaxLines)
                    _lines.RemoveFirst();
            }
        }

        internal string ToText()
        {
            lock (_lock) return string.Join(" | ", _lines);
        }
    }

    /// <summary>
    /// Result of KafkaNativePublisher.PublishMessage.
    /// IsSuccess = true: Kafka stored the message at Partition and Offset.
    /// IsSuccess = false: ErrorMessage explains what the process or an admin needs to fix.
    /// Technical failures throw, so the job suspends.
    /// </summary>
    [DataContract]
    public class KafkaPublishResult
    {
        /// <summary>True when Kafka confirmed it stored the message.</summary>
        [DataMember] public bool IsSuccess { get; set; }

        /// <summary>Topic the message was written to.</summary>
        [DataMember] public string Topic { get; set; }

        /// <summary>Partition the message landed in; -1 when it was not stored.</summary>
        [DataMember] public int Partition { get; set; }

        /// <summary>Position of the message in its partition; -1 when it was not stored.</summary>
        [DataMember] public long Offset { get; set; }

        /// <summary>Time Kafka recorded for the message, ISO 8601 UTC.</summary>
        [DataMember] public string Timestamp { get; set; }

        /// <summary>Subject of the client certificate used, e.g. CN=totalagility-prod.</summary>
        [DataMember] public string CertificateSubject { get; set; }

        /// <summary>Why the message was not stored. Empty when IsSuccess is true.</summary>
        [DataMember] public string ErrorMessage { get; set; }

        /// <summary>Time per stage plus whether the connection was reused, e.g. "Certificate=0.05s; Connect=0.00s; Send=0.08s; Producer=reused".</summary>
        [DataMember] public string Timings { get; set; }
    }
}