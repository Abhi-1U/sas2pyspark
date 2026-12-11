data lakehouse_smoke.orders;
    input id amount;
    datalines;
1 10
2 20
;
run;

data lakehouse_smoke.rated;
    set lakehouse_smoke.orders;
    rated_amount = sum(amount, 5);
run;

proc sql;
    create table lakehouse_smoke.totals as
    select count(*) as order_count, sum(rated_amount) as total
    from lakehouse_smoke.rated;
quit;
