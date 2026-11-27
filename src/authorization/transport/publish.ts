import { kafka, TOPIC } from "../../infrastructure/kafka/client.js";
import { eventKey, validate } from "../domain/index.js";
import type { PublicationAck } from "../models.js";
export function producer() {
  return kafka("fiber-humata").producer({
    allowAutoTopicCreation: false,
    idempotent: false,
    maxInFlightRequests: 1,
  });
}

export async function publish(
  events: unknown,
  { duplicate = false, topic = TOPIC } = {},
) {
  if (!Array.isArray(events) || !events.length)
    throw new Error("Provide a nonempty JSON array of events");
  const validated = events.map((event: unknown) => {
    validate(event);
    return event;
  }); // Validate the whole input before sending any messages.
  const client = producer();
  const receipts: PublicationAck[] = [];
  try {
    await client.connect();
    for (const event of [
      ...validated,
      ...(duplicate ? [validated.at(-1)!] : []),
    ]) {
      const acknowledgments = await client.send({
        topic,
        acks: -1,
        messages: [{ key: eventKey(event), value: JSON.stringify(event) }],
      });
      for (const ack of acknowledgments) {
        if (typeof ack.baseOffset !== "string")
          throw new Error("Event Hubs did not return a delivery offset.");
        const receipt = {
          topic: ack.topicName,
          partition: ack.partition,
          offset: ack.baseOffset,
        };
        receipts.push(receipt);
        console.log(`BROKER ACK: ${JSON.stringify(receipt)}`);
      }
    }
    return receipts;
  } finally {
    await client.disconnect();
  }
}
