SELECT
    -- Order
    o.order_id,
    o.order_number,
    o.order_date,
    o.customer_name,
    o.customer_email,
    o.shipping_address,
    o.order_status,
    o.total_items,
    o.subtotal          AS order_subtotal,
    o.discount_amount   AS order_discount,
    o.tax_amount        AS order_tax,
    o.total_amount      AS order_total,
    o.currency,
    o.created_at,
    -- Line item
    d.order_detail_id,
    d.quantity,
    d.unit_price        AS sold_unit_price,
    d.tax_rate          AS line_tax_rate,
    d.line_subtotal,
    d.line_tax,
    d.line_total,
    -- Product
    p.product_id,
    p.sku,
    p.product_name,
    p.category,
    p.unit_price        AS current_unit_price,
    p.stock_quantity,
    p.reorder_level,
    -- Payment
    pay.payment_id,
    pay.payment_mode,
    pay.payment_gateway,
    pay.transaction_id,
    pay.amount          AS payment_amount,
    pay.payment_status,
    pay.card_last4,
    pay.upi_vpa,
    pay.gateway_response,
    pay.paid_at,
    -- Invoice
    i.invoice_id,
    i.invoice_number,
    i.invoice_date,
    i.due_date,
    i.billing_name,
    i.billing_address,
    i.gstin,
    i.total_amount      AS invoice_total,
    i.invoice_status
FROM app.orders o
JOIN      app.order_details d   ON d.order_id   = o.order_id
JOIN      app.products      p   ON p.product_id = d.product_id
LEFT JOIN app.payments      pay ON pay.order_id = o.order_id
LEFT JOIN app.invoices      i   ON i.order_id   = o.order_id
-- Incremental window (filled in by db_connection.fetch_batch):
--   last_watermark = app.etl_watermark.last_watermark (exclusive lower bound)
--   window_end     = time the poll started            (inclusive upper bound)
--   batch_size     = max orders per pull; WITH TIES also takes every other
--                    order sharing the last created_at, so none is skipped.
WHERE o.order_id IN (
    SELECT w.order_id
    FROM app.orders w
    WHERE w.created_at >  %(last_watermark)s
      AND w.created_at <= %(window_end)s
    ORDER BY w.created_at
    FETCH FIRST %(batch_size)s ROWS WITH TIES
)
ORDER BY o.order_id, d.order_detail_id, pay.payment_id;