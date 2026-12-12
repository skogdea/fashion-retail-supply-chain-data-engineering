-- Gold layer query examples (Databricks SQL)


-- 1. Supplier delivery performance
SELECT *
FROM workspace.supply_chain_gold.supplier_delivery_performance
ORDER BY late_order_rate DESC, average_days_late DESC;

-- 2. Inventory requiring replenishment
SELECT Product_ID, Product_Name, Warehouse, Stock_On_Hand, Reorder_Level,
       Stock_Value_EUR, Supplier_Name, Country
FROM workspace.supply_chain_gold.inventory_health
WHERE Inventory_Status = 'Below Reorder Level'
ORDER BY Stock_Value_EUR DESC;

-- 3. Purchasing by product category
SELECT *
FROM workspace.supply_chain_gold.category_purchase_summary
ORDER BY ordered_cost_value_eur DESC;

-- 4. Monthly order volume
SELECT Order_Month, COUNT(DISTINCT Order_ID) AS purchase_orders,
       SUM(Quantity_Ordered) AS units_ordered
FROM workspace.supply_chain_gold.order_analytics
GROUP BY Order_Month
ORDER BY Order_Month;

-- Validation 1: Order analytics
SELECT *
FROM workspace.supply_chain_gold.order_analytics
LIMIT 10;

-- Validation 2: Supplier delivery performance
SELECT *
FROM workspace.supply_chain_gold.supplier_delivery_performance;

-- Validation 3: Category Purchase Summary
SELECT *
FROM workspace.supply_chain_gold.category_purchase_summary;

-- Validation 4: Inventory Healty
SELECT *
FROM workspace.supply_chain_gold.inventory_health
LIMIT 10;
