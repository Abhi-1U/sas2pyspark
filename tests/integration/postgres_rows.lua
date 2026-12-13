-- MIT License
--
-- Copyright (c) 2026 Abhishek Ulayil
--
-- Permission is hereby granted, free of charge, to any person obtaining a copy
-- of this software and associated documentation files (the "Software"), to deal
-- in the Software without restriction, including without limitation the rights
-- to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
-- copies of the Software, and to permit persons to whom the Software is
-- furnished to do so, subject to the following conditions:
--
-- The above copyright notice and this permission notice shall be included in all
-- copies or substantial portions of the Software.
--
-- THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
-- IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
-- FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
-- AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
-- LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
-- OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
-- SOFTWARE.

-- Run from the package root. Pipe stdout to psql with ON_ERROR_STOP enabled.
-- All relations live in the connection's private temporary schema.
package.path = './src/?.lua;./src/?/init.lua;'..package.path
local compiler = require('sas2pyspark')
local result = compiler.transpile([[
  data Working;
    set source;
    amount=amount+2;
    where amount > 1;
    prior=amount*2;
    if prior >= 10;
    amount=amount+1;
    ratio=amount/divisor;
    keep id prior amount ratio;
  run;
  proc sql;
    create table final as select * from work.working;
  quit;
  data literals;
    'Bob''s amount'n=1/2;
    txt='O''Brien';
    x=.A;
    total=sum(.,1,2);
    average=mean(1,.,2);
    all_missing=sum(.,.);
    overflow=1e308*1e308;
    counted=n(overflow);
  run;
  data overflow_rows;
    set overflow_source;
    product=a*b;
    added=a+b;
    subtracted=-a-b;
    divided=a/d;
    counted=n(product,added,subtracted,divided);
    keep id product added subtracted divided counted;
  run;
]],{missing_policy='collapse',strict=false,schema_provider={
  source={{name='id',type='numeric'},{name='amount',type='numeric'},{name='divisor',type='numeric'}},
  overflow_source={{name='id',type='numeric'},{name='a',type='numeric'},{name='b',type='numeric'},{name='d',type='numeric'}},
}})
if not result.ok then
  for _,d in ipairs(result.diagnostics) do io.stderr:write(d.code,' ',d.message,'\n') end
  os.exit(1)
end
print([[
SET search_path TO pg_temp;
CREATE TEMP TABLE source(id double precision, amount double precision, divisor double precision);
INSERT INTO source VALUES (1,NULL,1),(2,1,1),(3,2,1),(4,3,0),(5,4,2),(5,4,2);
CREATE TEMP TABLE overflow_source(id double precision, a double precision, b double precision, d double precision);
INSERT INTO overflow_source VALUES (1,1e308,1e308,1e-308),(2,6,2,3),(3,NULL,2,0),
  (4,8.988465674311579e307,2,0.5);
]])
for _,s in ipairs(result.sql.statements) do print(s.sql..';\n') end
print([[
DO $check$
DECLARE
  columns text[];
BEGIN
  IF EXISTS (
    WITH expected(id,prior,amount,ratio) AS (VALUES (4,10,6,NULL::double precision),(5,12,7,3.5),(5,12,7,3.5))
    SELECT * FROM ((SELECT id,prior,amount,ratio FROM final EXCEPT ALL SELECT * FROM expected)
      UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT id,prior,amount,ratio FROM final)) mismatch
  ) THEN RAISE EXCEPTION 'Incorrect values or row multiplicities'; END IF;
  SELECT array_agg(attname::text ORDER BY attnum) INTO columns
    FROM pg_attribute WHERE attrelid='final'::regclass AND attnum>0 AND NOT attisdropped;
  IF columns IS DISTINCT FROM ARRAY['id','amount','prior','ratio'] THEN
    RAISE EXCEPTION 'Wrong projection or column order: %',columns;
  END IF;
  IF (SELECT count(*) FROM literals)<>1 OR NOT EXISTS (
    SELECT FROM literals WHERE "Bob's amount"=0.5 AND txt='O''Brien' AND x IS NULL
      AND pg_typeof("Bob's amount")='double precision'::regtype
      AND pg_typeof(x)='double precision'::regtype
      AND total=3 AND average=1.5 AND all_missing IS NULL
      AND overflow IS NULL AND counted=0
  ) THEN RAISE EXCEPTION 'Incorrect literal or no-SET semantics'; END IF;
  IF EXISTS (
    WITH expected(id, product, added, subtracted, divided, counted) AS (
      VALUES (1, NULL::double precision, NULL::double precision, NULL::double precision, NULL::double precision, 0),
             (2, 12, 8, -8, 2, 4), (3, NULL, NULL, NULL, NULL, 0),
             (4, '1.7976931348623157e308'::double precision, '8.988465674311579e307'::double precision,
                 '-8.988465674311579e307'::double precision, '1.7976931348623157e308'::double precision, 4)
    )
    SELECT * FROM ((SELECT * FROM overflow_rows EXCEPT ALL SELECT * FROM expected)
      UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM overflow_rows)) mismatch
  ) THEN RAISE EXCEPTION 'Incorrect overflow handling'; END IF;
END
$check$;
SELECT 'sas2pyspark row checks passed' AS result;
]])
