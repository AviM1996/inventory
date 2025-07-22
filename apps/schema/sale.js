module.exports = (sequelize, DataTypes) => {
  const sale = sequelize.define("sale", {
    product_id: { type: DataTypes.INTEGER },
    quantity_sold: { type: DataTypes.INTEGER },
    total_cost: { type: DataTypes.FLOAT },
    sold_at: {type: DataTypes.DATE,allowNull: false},
    timestamp: { type: DataTypes.DATE },
  });

  return sale;
};
