const {inventoryBatchModel } = require('../schema');
const { Op } = require("sequelize");


async function getAvailableBatches(product_id) {
  return await inventoryBatchModel.findAll({
    where: { product_id, remaining_quantity: { [Op.gt]: 0 } },
    order: [['timestamp', 'ASC']],
  });
}

async function updateBatchQuantity(batch, usedQty) {
  batch.remaining_quantity -= usedQty;
  await batch.save();
}

module.exports = { getAvailableBatches, updateBatchQuantity };
