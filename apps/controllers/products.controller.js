const { Kafka, logLevel } = require("kafkajs");
const { Op } = require("sequelize");
const { Sequelize } = require('sequelize');
const { inventoryBatchModel, saleModel, saleDetailsModel,productModel} = require("../schema");
const config = require('../db/config');
const { Validator } = require('node-input-validator');



const kafka = new Kafka({
  clientId: "product-api",
  brokers: [config.kafka.broker],
});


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
    const idExists = await productModel.findOne({
      where: { id: req.body.product_id }
    });
    if (!idExists) {
      return res.status(404).json({ message: "Product not exists" });
    }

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

    res.status(200).json({ message: "Purchase Successfully" });
  } catch (err) {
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
    const idExists = await productModel.findOne({
      where: { id: req.body.product_id }
    });

    if (!idExists) {
      return res.status(404).json({ message: "Product not exists" });
    }


    const batches = await inventoryBatchModel.findAll({
      where: { product_id: req.body.product_id },
      attributes: ['quantity'],
      raw: true,
    });

    const totalAvailable = batches.reduce((sum, batch) => sum + batch.quantity, 0);

    if (parseInt(req.body.quantity) > totalAvailable) {
      return res.status(400).json({
        status: false,
        message: `Insufficient inventory to fulfill the sale`,
      });
    }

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
      include: [
        {
          model: productModel,
          attributes: ['name']
        }
      ],
      raw: true,
      nest: true
    });

    console.log()
    const saleEvents = await saleModel.findAll({
      include: [
        {
          model: productModel,
          attributes: ['name']
        },
        {
          model: saleDetailsModel,
          attributes: ['batch_id', 'quantity_used', 'unit_cost'],
        },
      ],
      attributes: ['id', 'product_id', 'quantity_sold', 'total_cost', 'timestamp'],
      nest: true
    });

    const purchases = purchaseEvents.map(p => ({
      type: 'PURCHASE',
      product_id: p.product_id,
      product_name: p.product?.name || null,
      quantity: p.quantity,
      unit_price: p.unit_price,
      timestamp: p.timestamp,
    }));

    const sales = saleEvents.map(s => ({
      type: 'SALE',
      product_id: s.product_id,
      product_name: s.product?.name || null,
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
    res.status(500).json({ error: 'Internal Server Error',err });
  }
};

const getProductStockOverview = async (req, res) => {
  try {
    const batches = await inventoryBatchModel.findAll({
      attributes: [
        'product_id',
        [Sequelize.fn('SUM', Sequelize.col('quantity')), 'current_quantity'],
        [Sequelize.fn('SUM', Sequelize.literal('quantity * unit_price')), 'total_inventory_cost'],
        [Sequelize.fn('SUM', Sequelize.col('remaining_quantity')), 'remaining_quantity'],
        [Sequelize.fn('SUM', Sequelize.literal('remaining_quantity * unit_price')), 'remaining_total_cost'],
      ],
      include: [
        {
          model: productModel,
          attributes: ['name'], 
        },
      ],
      group: ['product_id', 'product.id'], 
      raw: false, 
    });

    const overview = batches.map(batch => {
      const quantity = parseFloat(batch.getDataValue('current_quantity'));
      const totalCost = parseFloat(batch.getDataValue('total_inventory_cost'));
      const remainingQuantity = parseFloat(batch.getDataValue('remaining_quantity'));
      const remainingCost = parseFloat(batch.getDataValue('remaining_total_cost'));

      return {
        product_id: batch.product_id,
        product_name: batch.product?.name || null,
        current_quantity: quantity,
        total_inventory_cost: totalCost,
        average_cost_per_unit: quantity > 0 ? parseFloat((totalCost / quantity).toFixed(2)) : 0,
        remaining_quantity: remainingQuantity,
        total_remaining_cost: remainingCost,
        average_remaining_cost_per_unit: remainingQuantity > 0 ? parseFloat((remainingCost / remainingQuantity).toFixed(2)) : 0,
      };
    });

    return res.status(200).json({ data: overview, message: 'Data fetched successfully' });
  } catch (error) {
    console.error('Error fetching stock overview:', error);
    return res.status(500).json({ error: `Internal server error: ${error.message}` });
  }
};


const getSalesWithFIFOCost = async (req, res) => {
  try {
    const purchaseEvents = await inventoryBatchModel.findAll({
      attributes: [
        'id',
        'product_id',
        'quantity',
        'remaining_quantity',
        'unit_price',
        'purchased_at',
        'timestamp',
      ],
      include: [
        {
          model: productModel,
          attributes: ['name'],
        },
      ],
    });

    const saleEvents = await saleModel.findAll({
      include: [
        {
          model: saleDetailsModel,
          attributes: ['batch_id', 'quantity_used', 'unit_cost'],
        },
        {
          model: productModel,
          attributes: ['name'],
        },
      ],
      attributes: ['id', 'product_id', 'quantity_sold', 'total_cost', 'timestamp'],
    });

    const productBatches = {};

    const events = [
      ...purchaseEvents.map(p => ({
        type: 'PURCHASE',
        batch_id: p.id,
        product_id: p.product_id,
        product_name: p.product?.name || 'Unknown',
        quantity: p.quantity,
        unit_price: p.unit_price,
        timestamp: p.timestamp,
      })),
      ...saleEvents.map(s => ({
        type: 'SALE',
        sale_id: s.id,
        product_id: s.product_id,
        product_name: s.product?.name || 'Unknown',
        quantity: s.quantity_sold,
        timestamp: s.timestamp,
        saleDetails: s.saleDetails,
      })),
    ].sort((a, b) => new Date(a.timestamp) - new Date(b.timestamp));

    const saleResults = [];

    for (const event of events) {
      const pid = event.product_id;

      if (!productBatches[pid]) productBatches[pid] = [];

      if (event.type === 'PURCHASE') {
        productBatches[pid].push({
          batch_id: event.batch_id,
          remaining_quantity: event.quantity,
          unit_price: event.unit_price,
          timestamp: event.timestamp,
        });
      } else if (event.type === 'SALE') {
        let qtyToFulfill = event.quantity;
        let totalCost = 0;
        const usedBatches = [];

        for (const batch of productBatches[pid]) {
          if (qtyToFulfill <= 0) break;

          const usedQty = Math.min(qtyToFulfill, batch.remaining_quantity);
          const cost = usedQty * batch.unit_price;

          batch.remaining_quantity -= usedQty;
          qtyToFulfill -= usedQty;
          totalCost += cost;

          usedBatches.push({
            batch_id: batch.batch_id,
            quantity_used: usedQty,
            unit_cost: batch.unit_price,
            total_cost: cost,
          });
        }

        saleResults.push({
          sale_id: event.sale_id,
          product_id: pid,
          product_name: event.product_name,
          quantity_sold: event.quantity,
          total_fifo_cost: totalCost,
          batches_used: usedBatches,
          timestamp: event.timestamp,
        });
      }
    }

    return res.status(200).json({data:saleResults,message:"Data Fatched Successfully"});

  } catch (error) {
    console.error('❌ Error in FIFO Cost Calculation:', error);
    return res.status(500).json({
      error: 'Internal Server Error',
      details: error.message,
    });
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
