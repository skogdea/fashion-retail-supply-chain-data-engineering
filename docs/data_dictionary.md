# Data Dictionary

## Source tables
### Orders
`Order_ID` (purchase-order key), `Product_ID`, `Supplier_ID`, `Order_Date`,
`Expected_Delivery_Date`, `Actual_Delivery_Date`, `Quantity_Ordered`, `Order_Status`.

### Inventory
`Product_ID`, `Warehouse`, `Stock_On_Hand`, `Reorder_Level`,
`Stock_Value_EUR`, `Snapshot_Date`. Natural key: Product + Warehouse + Snapshot Date.

### Products
`Product_ID` (product key), `Product_Name`, `Category`, `Season`, `Supplier_ID`,
`Unit_Cost_EUR`, `Retail_Price_EUR`.

### Suppliers
`Supplier_ID` (supplier key), `Supplier_Name`, `Country`,
`Standard_Lead_Time_Days`, `Supplier_Rating`.

## Silver derivations
- `Days_Late`: actual delivery date minus expected delivery date, only when delivered.
- `Is_Delivered`: whether an actual delivery date is present.
- `Is_Late`: actual delivery date is later than expected; null for undelivered orders.
- `Order_Month`: first day of the order month.
- `Is_Below_Reorder`: stock on hand is below reorder level.
- `Stock_Coverage_Ratio`: stock on hand divided by reorder level, when reorder level > 0.

## Gold tables
- `supplier_delivery_performance`: order counts, units, delivery counts, late rate,
  average days late, standard lead time and supplier rating by supplier.
- `inventory_health`: inventory positions enriched with product and supplier attributes.
- `category_purchase_summary`: purchase-order volume and estimated ordered cost by category.
- `order_analytics`: denormalised order-level mart for BI reporting.
