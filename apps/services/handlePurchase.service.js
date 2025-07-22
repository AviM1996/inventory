const { inventoryBatchModel } = require('../schema');

async function handlePurchase(event) {
  const { product_id, quantity, unit_price,purchased_at,timestamp } = event;

  await inventoryBatchModel.create({
    product_id,
    quantity,
    remaining_quantity: quantity,
    unit_price,
    purchased_at,
    timestamp
  });

  console.log(`Purchase recorded: ${quantity} units of product ${product_id}`);
}

module.exports = { handlePurchase };