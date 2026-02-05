using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http.Headers;
using System.Net.Http;
using System.Text;
using System.Threading.Tasks;

using Newtonsoft.Json;
using Newtonsoft.Json.Linq;

namespace Tungsten.Integration.Kafka
{
    // -------------------------
    // Result DTO
    // -------------------------
    public class PublishResult
    {
        public bool Success { get; set; }
        public int StatusCode { get; set; }
        public string ResponseBody { get; set; }
        public string Error { get; set; }
    }
    public class KafkaEventPublisher
    {
        // -------------------------
        // TA Server Variable names
        // -------------------------
        public const string KafkaRest_BaseUrl = "KafkaRest_BaseUrl";
        public const string Kafka_ClusterId = "Kafka_ClusterId";
        public const string Kafka_TopicName = "Kafka_TopicName";
        public const string Kafka_ApiKey = "Kafka_ApiKey";
        public const string Kafka_ApiSecret = "Kafka_ApiSecret";
        public const string KafkaRest_TimeoutMs = "KafkaRest_TimeoutMs"; // optional

       

        // -------------------------
        // Confluent REST DTOs
        // -------------------------
        internal class KafkaTypedValue
        {
            [JsonProperty("type")]
            public string Type { get; set; }

            [JsonProperty("data")]
            public string Data { get; set; }
        }

        internal class KafkaRecordRequest
        {
            [JsonProperty("key", NullValueHandling = NullValueHandling.Ignore)]
            public KafkaTypedValue Key { get; set; }

            [JsonProperty("value")]
            public KafkaTypedValue Value { get; set; }
        }

        private class KafkaConfig
        {
            public string BaseUrl { get; set; }
            public string ClusterId { get; set; }
            public string TopicName { get; set; }
            public string ApiKey { get; set; }
            public string ApiSecret { get; set; }
            public int TimeoutMs { get; set; }
        }

        // =========================================================
        // ENTRY POINT
        // =========================================================
        public PublishResult PublishJobEvent(string taSessionId,string taSdkUrl,string eventType,string processName,string jobId,string environment,string AdditionalDataJson,string timestampUtc)
        {
            KafkaConfig cfg = GetKafkaConfigFromServerVariables(taSessionId, taSdkUrl);

            // Parse user data
            object dataObj = null;
            if (!string.IsNullOrWhiteSpace(AdditionalDataJson))
            {
                try
                {
                    dataObj = JToken.Parse(AdditionalDataJson);
                }
                catch
                {
                    dataObj = AdditionalDataJson;
                }
            }

            string ts = !string.IsNullOrWhiteSpace(timestampUtc)
                ? timestampUtc
                : DateTime.UtcNow.ToString("o");

            var payload = new
            {
                eventType = eventType,
                processName = processName,
                jobId = jobId,
                environment = environment,
                timestampUtc = ts,
                data = dataObj
            };

            return PublishJsonRecord(cfg, jobId, payload);
        }

        // =========================================================
        // Core REST publish
        // =========================================================
        private PublishResult PublishJsonRecord(KafkaConfig cfg, string kafkaKey, object payloadObject)
        {
            string baseUrl = (cfg.BaseUrl ?? string.Empty).Trim().TrimEnd('/');

            string url =
                $"{baseUrl}/kafka/v3/clusters/{Uri.EscapeDataString(cfg.ClusterId)}/topics/{Uri.EscapeDataString(cfg.TopicName)}/records";

            string payloadJson = JsonConvert.SerializeObject(payloadObject);

            var record = new KafkaRecordRequest
            {
                Key = string.IsNullOrWhiteSpace(kafkaKey)
                    ? null
                    : new KafkaTypedValue { Type = "STRING", Data = kafkaKey },

                Value = new KafkaTypedValue { Type = "JSON", Data = payloadJson }
            };

            string requestJson = JsonConvert.SerializeObject(record);

            HttpClient httpClient = new HttpClient();
            if (cfg.TimeoutMs > 0)
                httpClient.Timeout = TimeSpan.FromMilliseconds(cfg.TimeoutMs);

            HttpRequestMessage request = new HttpRequestMessage(HttpMethod.Post, url);
            request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));

            string basic = Convert.ToBase64String(
                Encoding.UTF8.GetBytes($"{cfg.ApiKey}:{cfg.ApiSecret}")
            );
            request.Headers.Authorization = new AuthenticationHeaderValue("Basic", basic);

            request.Content = new StringContent(requestJson, Encoding.UTF8, "application/json");

            try
            {
                var response = httpClient.SendAsync(request).GetAwaiter().GetResult();
                var body = response.Content.ReadAsStringAsync().GetAwaiter().GetResult();

                return new PublishResult
                {
                    Success = response.IsSuccessStatusCode,
                    StatusCode = (int)response.StatusCode,
                    ResponseBody = body,
                    Error = response.IsSuccessStatusCode ? null : response.ReasonPhrase
                };
            }
            catch (Exception ex)
            {
                return new PublishResult
                {
                    Success = false,
                    StatusCode = 0,
                    Error = ex.ToString()
                };
            }
        }

       
        private KafkaConfig GetKafkaConfigFromServerVariables(string taSessionId, string taSdkUrl)
        {
            ServerVariableHelper helper = new ServerVariableHelper();

            List<string> vars = new List<string>
            {
                KafkaRest_BaseUrl,
                Kafka_ClusterId,
                Kafka_TopicName,
                Kafka_ApiKey,
                Kafka_ApiSecret
            };

            var sv = helper.GetServerVariables(taSessionId, taSdkUrl, vars);

            int timeoutMs = 30000;
            try
            {
                var svTimeout = helper.GetServerVariables(
                    taSessionId,
                    taSdkUrl,
                    new List<string> { KafkaRest_TimeoutMs }
                );

                int parsed;
                if (int.TryParse(svTimeout[KafkaRest_TimeoutMs].Value, out parsed))
                    timeoutMs = parsed;
            }
            catch
            {
                // optional
            }

            return new KafkaConfig
            {
                BaseUrl = sv[KafkaRest_BaseUrl].Value,
                ClusterId = sv[Kafka_ClusterId].Value,
                TopicName = sv[Kafka_TopicName].Value,
                ApiKey = sv[Kafka_ApiKey].Value,
                ApiSecret = sv[Kafka_ApiSecret].Value,
                TimeoutMs = timeoutMs
            };
        }
    }
}
