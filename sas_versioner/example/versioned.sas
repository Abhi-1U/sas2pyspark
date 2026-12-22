DATA WORK.ORDERS_step_1;
SET LIB.ORDERS;
/* logic here */
RUN;

DATA WORK.ORDERS_step_2;
SET WORK.ORDERS_step_1;
/* logic here */
RUN;

DATA WORK.ORDERS_step_3;
MERGE WORK.ORDERS_step_2 LIB.PAYMENTS;
bY order_id;
RUN;
