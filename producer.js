const { Kafka } = require("kafkajs");
const config = require('./apps/db/config');

const kafka = new Kafka({
  clientId: "my-producer-app",
  brokers: [config.kafka.broker],
});

const producer = kafka.producer();

const run = async () => {
  try {
    await producer.connect();

    const message = {
      value: JSON.stringify({ name: "Avisheks", msg: "Hello from producer 🚀" }),
    };

    await producer.send({
      topic: "my-topic",
      messages: [message],
    });

    console.log("Message sent:", message.value);
    await producer.disconnect();
  } catch (err) {
    console.error("Error in producer:", err);
  }
};

run();
