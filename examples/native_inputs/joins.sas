proc sql;
  create table work.enriched as
  select distinct T1.*, T2.col as customer_name, T3.col as store_name,
         T1.quantity * T1.unit_price as gross
  from work.orders T1
  left join work.customers T2 on T1.customer_id = T2.id
  left join work.stores T3 on T1.store_id = T3.id;

quit;

proc sql;
  create table work.reordered as
  select T3.*, T1.col as customer_name, T2.col as store_name
  from work.orders T3
  left join work.customers T1 on T3.customer_id = T1.id
  left join work.stores T2 on T3.store_id = T2.id;

  create table work.formatted as
  select T1.*, T2.col as customer_name, T3.col as store_name,
         put(T1.quantity, z5.) as quantity_code
  from work.orders T1
  left join work.customers T2 on T1.customer_id = T2.id
  left join work.stores T3 on T1.store_id = T3.id;
quit;
