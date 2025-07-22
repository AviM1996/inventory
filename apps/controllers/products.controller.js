const { Kafka } = require("kafkajs");
const { productModel } = require("../schema");
const { Op } = require("sequelize");
const { Sequelize } = require('sequelize');
const { inventoryBatchModel, saleModel, saleDetailsModel } = require("../schema");
const config = require('../db/config');
const { Validator } = require('node-input-validator');

// console.log("Config:", config.kafka);


const kafka = new Kafka({
  clientId: "product-api",
  brokers: [config.kafka.broker],
});

// console.log("Kafka instance:", kafka);

const producer = kafka.producer();
producer.connect();

const addProduct = async (req, res) => {
  const v = new Validator(req.body, {
    name: 'required',
    sku: 'required',
    price: 'required'
  });

  const matched = await v.check();

  if (!matched) {
    return res.status(400).json({
      status: false,
      message: 'Validation failed. Please check the input fields.',
      errors: v.errors
    });
  }
  try {
    const { name, sku, price } = req.body;

    if (!name || !sku || !price) {
      return res.status(400).json({ message: "name, sku, price required" });
    }

    const exists = await productModel.findOne({ where: { sku } });

    if (exists) {
      return res.status(202).json({ message: "Product already exists" });
    }

    const event = {
      type: "PRODUCT_ADD",
      payload: { name, sku, price },
    };

    await producer.send({
      topic: "inventory-events",
      messages: [{ value: JSON.stringify(event) }],
    });

    return res.status(200).json({ message: "Product saved Successfully" });
  } catch (error) {
    return res.status(500).json({ message: "Internal Server Error" });
  }

};

const updateProduct = async (req, res) => {
  const v = new Validator(req.body, {
    id: 'required',
    name: 'required',
    sku: 'required',
    price: 'required'
  });

  const matched = await v.check();

  if (!matched) {
    return res.status(400).json({
      status: false,
      message: 'Validation failed. Please check the input fields.',
      errors: v.errors
    });
  }
  try {
    const { id, name, sku, price } = req.body;

    if (!id || !name || !sku || !price) {
      return res.status(400).json({ message: "id,name, sku, price required" });
    }

    const idExists = await productModel.findOne({ where: { id } });

    if (!idExists) {
      return res.status(404).json({ message: "Product not exists" });
    }

    const skuExists = await productModel.findOne({
      where: {
        sku,
        id: { [Op.ne]: id },
      },
    });

    if (skuExists) {
      return res.status(409).json({ message: `SKU already exists` });
    }

    const event = {
      type: "PRODUCT_UPDATE",
      payload: { id, name, sku, price },
    };

    await producer.send({
      topic: "inventory-events",
      messages: [{ value: JSON.stringify(event) }],
    });

    return res.status(200).json({ message: "Product Update Successfully" });
  } catch (err) {
    return res.status(500).json({ message: "Internal Server Error" });
  }
};

const viewProduct = async (req, res) => {
  try {
    const page = parseInt(req.query.page) || 1;
    const limit = parseInt(req.query.limit) || 50;
    const offset = (page - 1) * limit;

    const { count, rows: products } = await productModel.findAndCountAll({
      limit,
      offset,
      order: [["createdAt", "DESC"]],
    });

    return res.status(200).json({
      total: count,
      page,
      pageSize: limit,
      data: products,
    });
  } catch (error) {
    return res.status(500).json({ message: "Internal Server Error" });
  }
};

const purchase = async (req, res) => {
  const v = new Validator(req.body, {
    product_id: 'required',
    quantity: 'required',
    unit_price: 'required'
  });

  const matched = await v.check();

  if (!matched) {
    return res.status(400).json({
      status: false,
      message: 'Validation failed. Please check the input fields.',
      errors: v.errors
    });
  }
  try {
    const dataEvent = {
      product_id: req.body.product_id,
      quantity: req.body.quantity,
      unit_price: req.body.unit_price,
      purchased_at: new Date().toISOString(),
      timestamp: new Date().toISOString(),
    };

    const event = {
      type: "PURCHASE",
      payload: dataEvent,
    };

    await producer.send({
      topic: "inventory-events",
      messages: [{ value: JSON.stringify(event) }],
    });

    // await sendToKafka("purchase-events", event);
    res.status(200).json({ message: "Purchase Successfully" });
  } catch (err) {
    // console.error(err);
    res.status(500).json({ error: "Failed to send purchase event" });
  }
};

const sale = async (req, res) => {
  const v = new Validator(req.body, {
    product_id: 'required',
    quantity: 'required',
  });

  const matched = await v.check();

  if (!matched) {
    return res.status(400).json({
      status: false,
      message: 'Validation failed. Please check the input fields.',
      errors: v.errors
    });
  }
  try {
    const dataEvent = {
      product_id: req.body.product_id,
      quantity: req.body.quantity,
      sold_at: new Date().toISOString(),
      timestamp: new Date().toISOString(),
    };
    const event = {
      type: "SALE",
      payload: dataEvent,
    };

    await producer.send({
      topic: "inventory-events",
      messages: [{ value: JSON.stringify(event) }],
    });
    res.status(200).json({ message: "Sale Successfully" });
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "Failed to send sale event" });
  }
};

const getInventoryEvents = async (req, res) => {
  try {
    const purchaseEvents = await inventoryBatchModel.findAll({
      attributes: ['product_id', 'quantity', 'unit_price', 'timestamp'],
      raw: true,
    });

    const saleEvents = await saleModel.findAll({
      include: [
        {
          model: saleDetailsModel,
          attributes: ['batch_id', 'quantity_used', 'unit_cost'],
        },
      ],
      attributes: ['id', 'product_id', 'quantity_sold', 'total_cost', 'timestamp'],
    });

    // Transform purchases
    const purchases = purchaseEvents.map(p => ({
      type: 'PURCHASE',
      product_id: p.product_id,
      quantity: p.quantity,
      unit_price: p.unit_price,
      timestamp: p.timestamp,
    }));

    // Transform sales
    const sales = saleEvents.map(s => ({
      type: 'SALE',
      product_id: s.product_id,
      quantity: s.quantity_sold,
      total_cost: s.total_cost,
      timestamp: s.timestamp,
      batches: s.saleDetails.map(d => ({
        batch_id: d.batch_id,
        quantity_used: d.quantity_used,
        unit_cost: d.unit_cost,
      })),
    }));

    const events = [...purchases, ...sales].sort(
      (a, b) => new Date(a.timestamp) - new Date(b.timestamp)
    );

    res.status(200).json(events);
  } catch (err) {
    console.error('❌ Error:', err);
    res.status(500).json({ error: 'Internal Server Error' });
  }
};

const getProductStockOverview = async (req, res) => {
  try {
    const batches = await inventoryBatchModel.findAll({
      attributes: [
        'product_id',
        [Sequelize.fn('SUM', Sequelize.col('quantity')), 'current_quantity'],
        [Sequelize.fn('SUM', Sequelize.literal('quantity * unit_price')), 'total_inventory_cost']
      ],
      group: ['product_id'],
      raw: true
    });

    const overview = batches.map(batch => {
      const quantity = parseFloat(batch.current_quantity);
      const totalCost = parseFloat(batch.total_inventory_cost);
      return {
        product_id: batch.product_id,
        current_quantity: quantity,
        total_inventory_cost: totalCost,
        average_cost_per_unit: quantity > 0 ? parseFloat((totalCost / quantity).toFixed(2)) : 0
      };
    });

    return res.status(200).json({ data: overview, message: "Data fatched successfully" });
  } catch (error) {
    res.status(500).json({ error: `Internal server error${error}` });
  }
};

const getSalesWithFIFOCost = async (req, res) => {
  try {
    const sales = await saleModel.findAll({
      include: [
        {
          model: saleDetailsModel,
          as: 'saleDetails',
        },
      ],
      order: [['timestamp', 'ASC']],
    });

    const results = [];

    for (const sale of sales) {
      const productId = sale.product_id;
      let qtyToFulfill = sale.quantity_sold;
      let fifoCost = 0;

      const fifoBatches = await inventoryBatchModel.findAll({
        where: {
          product_id: productId,
          remaining_quantity: {
            [Op.gt]: 0,
          },
        },
        order: [['timestamp', 'ASC']],
      });

      const batchDetails = [];

      for (const batch of fifoBatches) {
        if (qtyToFulfill <= 0) break;

        const usedQty = Math.min(qtyToFulfill, batch.remaining_quantity);
        const cost = usedQty * batch.unit_price;

        fifoCost += cost;

        batchDetails.push({
          batch_id: batch.id,
          quantity_used: usedQty,
          unit_price: batch.unit_price,
          cost: cost,
        });

        qtyToFulfill -= usedQty;

        batch.remaining_quantity -= usedQty;
        await batch.save();
      }

      results.push({
        sale_id: sale.id,
        product_id: productId,
        quantity_sold: sale.quantity_sold,
        total_fifo_cost: fifoCost,
        batches_used: batchDetails,
        timestamp: sale.timestamp,
      });
    }

    res.status(200).json(results);
  } catch (err) {
    res.status(500).json({ error: 'Internal Server Error', detail: err.message });
  }
};

module.exports = {
  addProduct,
  updateProduct,
  viewProduct,
  purchase,
  sale,
  getInventoryEvents,
  getProductStockOverview,
  getSalesWithFIFOCost
};
