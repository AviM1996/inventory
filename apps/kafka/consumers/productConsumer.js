const { Kafka } = require("kafkajs");
const { productModel } = require("../../schema");
const { handlePurchase } = require("../../services/handlePurchase.service");
const handleSale = require("../../services/handleSales.service");
const config = require('../../db/config'); 

const kafka = new Kafka({
  clientId: "product-service",
  brokers: [config.kafka.broker],
});

const consumer = kafka.consumer({ groupId: "product-group" });

const eventHandlers = {
  PRODUCT_ADD: async ({ name, sku, price }) => {
    const exists = await productModel.findOne({ where: { sku } });
    if (!exists) {
      await productModel.create({ name, sku, price });
      console.log(`Product saved: ${sku}`);
    } else {
      console.log(`Product already exists: ${sku}`);
    }
  },

  PRODUCT_UPDATE: async ({ id, name, sku, price }) => {
    const existingProductWithSameSKU = await productModel.findOne({
      where: { sku },
    });

    if (existingProductWithSameSKU && existingProductWithSameSKU.id !== id) {
      console.warn(`SKU "${sku}" already exists for another product.`);
      return {
        statusCode: 409, 
        message: `SKU "${sku}" already exists.`,
      };
    }

    const result = await productModel.update(
      { name, sku, price },
      { where: { id } }
    );

    console.log("Product updated successfully:", result);
    return {statusCode: 200,message: 'Product updated successfully.'};
  },

  PURCHASE: async (payload) => {
    await handlePurchase(payload);
  },

  SALE: async (payload) => {
    await handleSale(payload);
  },
};


async function startProductConsumer() {
  try {
    await consumer.connect();
    console.log("Consumer connected");

    await consumer.subscribe({topic: "inventory-events",fromBeginning: true});
    console.log("Listening to topic: inventory-events");

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          const event = JSON.parse(message.value.toString());
          // console.log("Received event:", event);

          const { type, payload } = event;

          const handler = eventHandlers[type];
          if (handler) {
            await handler(payload);
          } else {
            console.warn(`Unknown event type: ${type}`);
          }
        } catch (err) {
          console.error("Error parsing or processing event:", err);
        }
      },
    });

    console.log("All Kafka consumers started successfully!");
  } catch (e) {
    console.error("Kafka connection or setup failed:", e);
  }
}

module.exports={startProductConsumer}
