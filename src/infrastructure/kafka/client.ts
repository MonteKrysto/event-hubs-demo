import { Kafka, logLevel } from "kafkajs";

export const TOPIC = process.env.EVENTHUB_NAME || "prior-authorization";

export function kafka(clientId = "fiber-local-demo", retries = 6) {
  const protocol = process.env.KAFKA_SECURITY_PROTOCOL || "SASL_PLAINTEXT";
  if (!["SASL_PLAINTEXT", "SASL_SSL"].includes(protocol))
    throw new Error("Use SASL_PLAINTEXT locally or SASL_SSL in Azure");
  return new Kafka({
    clientId,
    brokers: (process.env.KAFKA_BOOTSTRAP_SERVERS || "localhost:59092").split(
      ",",
    ),
    ssl: protocol === "SASL_SSL",
    sasl: {
      mechanism: "plain",
      username: "$ConnectionString",
      password:
        process.env.EVENTHUB_CONNECTION_STRING ||
        "Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
    },
    logLevel: logLevel.ERROR,
    connectionTimeout: 2000,
    requestTimeout: 10000,
    retry: { retries, initialRetryTime: 300, maxRetryTime: 3000 },
  });
}
