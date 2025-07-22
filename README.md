<h1 align="center">Welcome to inventory 👋</h1>
<p>
  <a href="https://www.npmjs.com/package/inventory" target="_blank">
    <img alt="Version" src="https://img.shields.io/npm/v/inventory.svg">
  </a>
  <a href="localhost:8080/docs" target="_blank">
    <img alt="Documentation" src="https://img.shields.io/badge/documentation-yes-brightgreen.svg" />
  </a>
  <a href="#" target="_blank">
    <img alt="License: ISC" src="https://img.shields.io/badge/License-ISC-yellow.svg" />
  </a>
</p>

### ✨ [Demo](localhost:8080)

## Install

```sh
npm install
```
## Localy docker container write

docker compose -f kafka-docker-compose up -d 

## Usage

```sh
npm start
```




## Author

👤 **Avishek**

* Github: [@AviM1996](https://github.com/AviM1996)

## Show your support

Give a ⭐️ if this project helped you!

🧠 FIFO Business Logic Description (Inventory Management)
Context
You are managing inventory using the FIFO method. In this system, when a product is sold, it is assumed that the oldest stock (first purchased) is sold first. This is important for cost calculation and inventory accuracy.

🛒 1. Purchase Logic
When a purchase event occurs:

A new batch of a product is recorded in the database.

Each batch contains:

product_id

quantity (total bought)

remaining_quantity (how much is left to sell)

unit_price

purchased_at (purchase date)

timestamp (for ordering)

This data helps track how much of each product batch is available.

🧾 2. Sale Logic (FIFO Application)
When a sale happens:

The system receives a sale event with:

product_id

quantity (to be sold)

sold_at

timestamp

The system fetches available batches of the product (with remaining quantity > 0), ordered by oldest timestamp first.

It loops through each batch from oldest to newest, and:

Deducts quantity from the earliest batch first.

If one batch doesn’t have enough, it moves to the next.

Calculates cost as: usedQty * batch.unit_price.

This continues until the entire sale quantity is fulfilled.

If total available quantity is not enough, an error is thrown: "Insufficient inventory to fulfill the sale".

Once the sale is successfully fulfilled:

A new sale record is created.

For each batch used, a sale details record is created showing:

batch_id, quantity_used, unit_cost, and cost.

The total cost of the sale is calculated using the prices from the earliest batches (i.e., FIFO pricing).
