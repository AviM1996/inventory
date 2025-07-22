module.exports = (sequelize, DataTypes) => {
  const user = sequelize.define("user", {
    userName: { type: DataTypes.STRING },
    password: { type: DataTypes.STRING },
    timestamp: { type: DataTypes.DATE },
  });

  return user;
};