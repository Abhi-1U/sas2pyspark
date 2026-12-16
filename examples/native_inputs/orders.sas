data work.priced_orders;
  set work.orders;
  net_amount = quantity * unit_price - discount_amount;
  if net_amount >= 500 then priority = 'HIGH';
  else priority = 'BASE';
run;
