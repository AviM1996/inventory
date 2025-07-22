const { saleModel, saleDetailsModel } = require("../schema");
const { getAvailableBatches, updateBatchQuantity } = require("./fifo.service");

async function handleSale(event) {
  const { product_id, quantity, sold_at, timestamp } = event;

  if (!product_id) throw new Error("❌ product_id is required");
  if (!quantity || quantity <= 0) throw new Error("❌ quantity must be a positive number");
  if (!sold_at) throw new Error("❌ sold_at date is required");
  if (!timestamp) throw new Error("❌ timestamp is required");

  let remainingQty = quantity;
  let totalCost = 0;
  const batchUsages = [];

  const batches = await getAvailableBatches(product_id);
  if (!batches || batches.length === 0) {
    throw new Error("No stock available");
  }

  for (const batch of batches) {
    if (remainingQty <= 0) break;

    const usedQty = Math.min(remainingQty, batch.remaining_quantity);
    const cost = usedQty * batch.unit_price;

    await updateBatchQuantity(batch, usedQty);

    batchUsages.push({
      batch_id: batch.id,
      unit_cost: batch.unit_price,
      quantity_used: usedQty,
      cost,
    });

    totalCost += cost;
    remainingQty -= usedQty;
  }

  if (remainingQty > 0) {
    throw new Error("Insufficient inventory to fulfill the sale");
  }

  const sale = await saleModel.create({
    product_id,
    quantity_sold: quantity,
    total_cost: totalCost,
    sold_at,
    timestamp,
  });

  for (const usage of batchUsages) {
    await saleDetailsModel.create({
      sale_id: sale.id,
      batch_id: usage.batch_id,
      quantity_used: usage.quantity_used,
      unit_cost: usage.unit_cost,
      cost: usage.cost,
    });
  }

  console.log(
    `Sale completed: ${quantity} units of product ${product_id}, total ₹${totalCost}`
  );
}

module.exports= handleSale