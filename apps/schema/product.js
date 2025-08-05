module.exports = (sequelize, DataTypes) => {
  const product = sequelize.define("product", {
    name: { type: DataTypes.STRING, allowNull: false },
    sku: { type: DataTypes.STRING, allowNull: false, unique: true },
    // price: { type: DataTypes.FLOAT },
  });

  return product;
};
