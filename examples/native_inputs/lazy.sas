%let destination=reports.sales;
data priced;
  set work.orders;
  net = quantity * unit_price - discount_amount;
run;

proc sql;
  create table work.enriched as
  select T1.*, T2.col as customer_name
  from priced T1 left join work.customers T2
    on T1.customer_id = T2.id;

  create table work.formatted as
  select T1.*, put(T1.quantity, z5.) as quantity_code
  from work.enriched T1;
quit;

data &destination;
  set formatted;
  if net >= 500;
run;
