module.exports = (sequelize, DataTypes) => {
  const saleDetail = sequelize.define("saleDetail", {
    sale_id: { type: DataTypes.INTEGER },
    batch_id: { type: DataTypes.INTEGER },
    quantity_used: { type: DataTypes.INTEGER },
    unit_cost: { type: DataTypes.FLOAT },
    cost: { type: DataTypes.FLOAT },
  });

  return saleDetail;
};
