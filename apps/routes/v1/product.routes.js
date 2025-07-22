const express = require('express');
const router = express.Router();
const productController = require('../../controllers/products.controller');


router.post('/create', productController.addProduct);
router.post('/update', productController.updateProduct);
router.get('/view', productController.viewProduct);
router.post('/purchase', productController.purchase);
router.post('/sale', productController.sale);
router.get('/getInventoryEvents', productController.getInventoryEvents);
router.get('/getProductStockOverview', productController.getProductStockOverview);
router.get('/getSalesWithFifoCost', productController.getSalesWithFIFOCost);


module.exports = router;
