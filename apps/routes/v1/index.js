const express = require('express');
const router = express.Router();
const verifyToken=require("../../middileware/authMiddleware")

router.use('/auth', require('./auth.routes'));
router.use('/products',verifyToken, require('./product.routes'));

module.exports = router;