const { startProductConsumer } = require('./consumers/productConsumer');

async function initKafkaConsumers() {
  try {
    console.log('Starting Kafka consumers...');
    await Promise.all([ startProductConsumer() ]);
    console.log('All Kafka consumers started successfully!');
  } catch (error) {
    console.error('Error starting Kafka consumers:', error);
  }
}

module.exports = initKafkaConsumers;
