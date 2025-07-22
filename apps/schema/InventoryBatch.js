module.exports = (sequelize, DataTypes) => {
  const inventoryBatch = sequelize.define('inventoryBatch', {
    product_id: { type: DataTypes.INTEGER },
    quantity: { type: DataTypes.INTEGER },
    remaining_quantity: { type: DataTypes.INTEGER },
    unit_price: { type: DataTypes.FLOAT },
    purchased_at: {type: DataTypes.DATE,allowNull: false},
    timestamp: { type: DataTypes.DATE },
  });

  return inventoryBatch;
};