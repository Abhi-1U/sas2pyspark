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

local compiler=require('sas2pyspark')

describe('Shared Spark target compilation',function()
  local function compile(source,options)
    options=options or {}
    options.dialect=options.dialect or 'pyspark'
    return compiler.transpile(source,options)
  end

  it('expands parameters, loops and sequential macro assignments with an original source map',function()
    local source=[[
%let destination=initial;
%macro make(n=2);
  %let destination=renamed;
  data &destination.;
  %if &n gt 1 %then %do i=1 %to &n;
    x&i = &i;
  %end;
  %else %do;
    x1 = 40;
  %end;
  literal='&destination';
  run;
%mend make;
%make(n=3);
proc sql; select x3 from &destination.; quit;
]]
    local result=compile(source)
    assert.is_true(result.ok)
    assert.matches('data renamed;',result.ast.expanded_source,1,true)
    assert.matches('x3 = 3;',result.ast.expanded_source,1,true)
    assert.matches("literal='&destination';",result.ast.expanded_source,1,true)
    assert.is_true(#result.ast.source_map>1)
    assert.matches('def run(spark):',result.sql.python,1,true)
    assert.matches('queries.append(spark.sql(',result.sql.python,1,true)

    local invalid=compile('%let target=t;\ndata &target.;\n x=unknown;\nrun;\n')
    assert.is_false(invalid.ok)
    assert.equals('SEM-UNBOUND',invalid.diagnostics[1].code)
    assert.equals(3,invalid.diagnostics[1].span.start_line)
  end)

  for _,profile in ipairs{'generic','minio-hive','minio-delta'} do
    it('retains LET values and binds DataFrame names in '..profile,function()
      local r=compile([[
        %let src=orders;
        %let dest=scored;
        %let measure=amount;
        %let new=total;
        %let rate=2;
        %let enabled=1;
        %let unused=archive;
        %if &enabled %then %do;
          data work.&dest; set &src; &new=&measure*&rate; run;
        %end;
        proc sql; select &measure as &new from &src; quit;
        proc sql; select amount from orders; quit;
      ]],{spark_profile=profile,spark_fidelity='idiomatic',retain_macros=true,
        schema_provider={orders={{name='amount',type='numeric'}}}})
      assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
      local job=r.sql.python
      for _,text in ipairs{'SAS_UNUSED: str = "archive"','sas_unused: str = SAS_UNUSED','SAS_SRC: str = "orders"',
          'sas_measure: str = SAS_MEASURE','sas_rate: int = SAS_RATE','"work." + sas_dest',
          'spark.table(sas_src)','F.col(sas_measure)', '.alias(sas_new)',
          'Recompile SAS after changing SAS_ENABLED','Invalid SAS identifier for sas_dest',
          'spark.table("`orders`")','F.col("amount")'} do
        assert.matches(text,job,1,true)
      end
    end)
  end

  for _,profile in ipairs{'generic','minio-hive','minio-delta'} do
    it('exposes typed unused LET defaults in '..profile,function()
      local result=compile([[
        %let rate=0.0750;
        %let count=12;
        %let offset=-5;
        %let start=MDY(01, 01, 2026);
        %let day=%sysfunc(mdy(01,01,2026));
        %let code=00123;
        %let invalid=mdy(2,29,2025);
        %let blank=;
        %let formula=1+2;
        data x; a=1; run;
      ]],{spark_profile=profile,retain_macros=true})
      assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
      local job=result.sql.python
      for _,expected in ipairs{'SAS_RATE: float = 0.0750','SAS_COUNT: int = 12','SAS_OFFSET: int = -5',
          'SAS_START: date = date(2026, 1, 1)','SAS_DAY: int = (date(2026, 1, 1) - date(1960, 1, 1)).days','SAS_CODE: str = "00123"',
          'SAS_INVALID: str = "mdy(2,29,2025)"','SAS_BLANK: str = ""','SAS_FORMULA: str = "1+2"',
          'sas_rate: float = SAS_RATE','sas_start: date = SAS_START','sas_code: str = SAS_CODE'} do
        assert.matches(expected,job,1,true)
      end
      if profile~='generic' then
        assert.matches('--sas-rate", type=float',job,1,true)
        assert.matches('--sas-start", type=date.fromisoformat',job,1,true)
      end
    end)
  end

  it('shares one retained MDY date across Spark expressions and quoted text',function()
    local r=compile([[
      %let start=mdy(01,01,2026);
      data work.out; set orders; dt=&start; yr=year(&start); msg="&start"; run;
    ]],{spark_profile='generic',spark_fidelity='idiomatic',retain_macros=true,
      schema_provider={orders={{name='amount',type='numeric'}}}})
    assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
    for _,expected in ipairs{'from datetime import date','SAS_START: date = date(2026, 1, 1)',
        'SAS.mdy(sas_start.month, sas_start.day, sas_start.year)','SAS.year(',
        'mdy({0.month:02d},{0.day:02d},{0.year:04d})'} do
      assert.matches(expected,r.sql.python,1,true)
    end
  end)

  it('retains executed assignments in scope without changing normal output',function()
    local source=[[
      %let note=first;
      %let note=second;
      %if 0 %then %let skipped=never;
      %let cutoff=5;
      data x; a=&cutoff; run;
    ]]
    local plain=compile(source,{spark_profile='generic'})
    assert.is_true(plain.ok)
    assert.is_nil(plain.sql.python:find('SAS_NOTE',1,true))
    local result=compile(source,{spark_profile='generic',retain_macros=true})
    assert.is_true(result.ok)
    local job=result.sql.python
    assert.matches('SAS_NOTE: str = "first"',job,1,true)
    assert.matches('SAS_NOTE_2: str = "second"',job,1,true)
    assert.is_nil(job:find('SAS_SKIPPED',1,true))
    assert.matches('sas_cutoff: int = SAS_CUTOFF',job,1,true)
  end)

  it('binds scoped macro scalars, interpolated text and SQL predicates in the MinIO job',function()
    local result=compile([[
%let limit=2;
%macro part(value=);
  x=&value;
%mend;
data one;
  %part(value=&limit)
  msg="minimum &limit";
  fixed='literal &limit :sas_limit';
run;
%let limit=3;
data two; %part(value=&limit) run;
proc sql; select x from two where x >= &limit; quit;
]],{spark_profile='minio-hive'})
    assert.is_true(result.ok)
    local job=result.sql.python
    assert.matches('SAS_LIMIT: int = 2',job,1,true)
    assert.matches('sas_limit: int = SAS_LIMIT,',job,1,true)
    assert.matches('SAS_LIMIT_2: int = 3',job,1,true)
    assert.matches('sas_limit_2: int = SAS_LIMIT_2,',job,1,true)
    assert.matches('fit_sas_text("minimum " + str(sas_limit)',job,1,true)
    assert.matches('literal &limit :sas_limit',job,1,true)
    assert.matches('parser.add_argument("--sas-limit"',job,1,true)
    assert.matches('args=sql_parameters',job,1,true)
    assert.matches('(:sas_limit_2)',job,1,true)
    assert.is_nil(result.sql.statements[3].sql:find(':sas_limit_2',1,true))
  end)

  it('shares a callable function across complete simple sort macro invocations',function()
    local result=compile([[
%macro sort_by(in=,out=);
  proc sort data=&in out=&out; by id; run;
%mend;
%sort_by(in=orders,out=first)
%sort_by(in=first,out=second)
]],{spark_profile='minio-hive',schema_provider={orders={{name='id',type='numeric'}}}})
    assert.is_true(result.ok)
    local _,definitions=result.sql.python:gsub('def macro_sort_by%(', '')
    local _,calls=result.sql.python:gsub('= macro_sort_by%(', '')
    assert.equals(1,definitions)
    assert.equals(2,calls)
  end)

  it('preserves literal macro-looking tokens in DATALINES',function()
    local result=compile([[
%let target=raw;
data &target.;
  input word $;
  datalines4;
&bad
%abc
;;;;
run;
]])
    assert.is_true(result.ok)
    assert.matches('FROM VALUES',result.sql.statements[1].sql,1,true)
    assert.matches('&bad',result.sql.statements[1].sql,1,true)
    assert.matches('%abc',result.sql.statements[1].sql,1,true)
  end)

  it('expands nested calls using local variables and reevaluates %do %while',function()
    local source=[[
%let i=77;
%let label=global;
%macro write(value, suffix=%scan(first last,-1));
  %local value;
  data &label._&suffix.;
    x=&value;
    before="%length(&blank)";
    literal='%eval(100)';
  run;
%mend;
%macro build(list=);
  %local i label blank;
  %let i=1;
  %do %while(%length(%scan(&list,&i)) > 0);
    %let label=%scan(&list,&i);
    %write(%eval(&i+2*(6/-4)))
    %let i=%eval(&i+1);
  %end;
%mend;
%build(list=NORTH SOUTH)
%build(list=)
data &label.; x=&i; run;
]]
    for _,dialect in ipairs{'spark','pyspark'} do
      local r=compile(source,{dialect=dialect})
      assert.is_true(r.ok)
      assert.equals(3,#r.sql.statements)
      local expanded=r.ast.expanded_source
      assert.matches('data NORTH_last;',expanded,1,true)
      assert.matches('data SOUTH_last;',expanded,1,true)
      assert.matches('x=-1;',expanded,1,true)
      assert.matches('x=0;',expanded,1,true)
      assert.matches('before="0";',expanded,1,true)
      assert.matches("literal='%eval(100)';",expanded,1,true)
      assert.matches('data global; x=77;',expanded,1,true)
    end
  end)

  it('expands macro functions in SAS text and reports bounded evaluation errors',function()
    local r=compile('data %scan(A|B,2,|); x=%eval(14/3-2); run;')
    assert.is_true(r.ok)
    assert.matches('data B; x=2;',r.ast.expanded_source,1,true)
    for _,case in ipairs{
      {'%local i;', 'only inside a macro', 1},
      {'%macro m; %local i=1; %mend; %m', 'macro variable names', 1},
      {'%let x=1;\n%let x=%eval(&x/0);', 'Division by zero', 2},
      {'%let x=%eval(9007199254740991*4096);', 'out of range', 1},
      {'%macro m; %do %while(1); %end; %mend; %m', '100,000 operations', 1},
    } do
      local invalid=compile(case[1])
      assert.is_false(invalid.ok)
      assert.equals('MACRO-SUBSET',invalid.diagnostics[1].code)
      assert.matches(case[2],invalid.diagnostics[1].message,1,true)
      assert.equals(case[3],invalid.diagnostics[1].span.start_line)
    end
  end)

  it('expands constant SYSFUNC calls and captures scalar INTO values in Python',function()
    local source=[[
%let day=%sysfunc(mdy(6,30,2024));
%let label=%sysfunc(putn(&day,date9.));
%let n=%sysfunc(countw(NORTH SOUTH));
proc sql noprint; select max(x) into :v trimmed from src; quit;
data a;
  set src;
  n=&n;
  cutoff_label="&label";
  this=':__sas_macro_1';
  y=&v-x;
run;
proc sql noprint; select 10 into :v; quit;
data b; set a; y=&v-x; run;
proc sql; select y from b; quit;
]]
    local options={schema_provider={src={{name='x',type='numeric'}}}}
    local r=compile(source,options)
    assert.is_true(r.ok)
    assert.is_true(r.sql.requires_python)
    assert.matches('n=2;',r.ast.expanded_source,1,true)
    assert.matches('cutoff_label="30JUN2024";',r.ast.expanded_source,1,true)
    local python=r.sql.python
    assert.matches('macro_values[1] = numeric_sql(spark.sql(',python,1,true)
    assert.matches('macro_values[2] = numeric_sql(spark.sql(',python,1,true)
    assert.matches('+ macro_values[1] +',python,1,true)
    assert.matches('+ macro_values[2] +',python,1,true)
    assert.matches("':__sas_macro_1'",python,1,true)
    local _,query_count=python:gsub('queries%.append%(', '')
    assert.equals(1,query_count)
    options.dialect='spark'
    local invalid=compile(source,options)
    assert.is_false(invalid.ok)
    assert.equals('SEM-SQL-INTO',invalid.diagnostics[1].code)
  end)

  it('diagnoses structural runtime references and invalid SELECT INTO expressions',function()
    local capture='proc sql noprint; select 10 into :v; quit;\n'
    for _,case in ipairs{
      {capture..'%let copied=&v;', 'MACRO-SUBSET'},
      {capture..'data a&v.; x=2; run;', 'MACRO-RUNTIME'},
      {'proc sql noprint; select "text", 1 into :v; quit;', 'SEM-SQL-INTO'},
      {'proc sql noprint; select 10 into :v where 0; quit;', 'SEM-SQL-INTO'},
    } do
      local r=compile(case[1])
      assert.is_false(r.ok)
      assert.equals(case[2],r.diagnostics[1].code)
    end
  end)

  it('returns CSV artifacts with a separate runtime URI for both Spark targets',function()
    local source=[[
data t;
  infile cards dlm='09'x dsd truncover;
  input id label :$9. day :date9.;
  cards;
1	%label	29FEB2024
2
;
run;
]]
    for _,target in ipairs{'spark','pyspark'} do
      local r=compile(source,{dialect=target,spark_datalines_uri='s3a://bucket/import'})
      assert.is_true(r.ok)
      local file=r.sql.datalines_files[1]
      assert.matches('s3a://bucket/import/',file.path,1,true)
      assert.matches('1,"%label   ",23435,1',file.content,1,true)
      assert.matches('2,"         ",,2',file.content,1,true)
      assert.is_nil(r.sql.statements[1].sql:find('FROM VALUES',1,true))
      assert.matches('FROM_CSV(',r.sql.statements[1].sql,1,true)
      if target=='pyspark' then assert.matches('.csv(',r.sql.python,1,true) end
    end
  end)

  it('rejects conditional queue calls without an observation sequence across both targets',function()
    local source='data t; set source; if x > 0 then prev=lag(x); run;'
    local schemas={source={{name='x',type='numeric'}}}
    for _,target in ipairs{'pyspark','spark'} do
      local result=compile(source,{dialect=target,schema_provider=schemas})
      assert.is_false(result.ok)
      assert.is_nil(result.sql)
      assert.equals('SEM-LAG-CONTEXT',result.diagnostics[1].code)
    end
  end)

  it('renders a compounded counted DO through the DataFrame API',function()
    local result=compile([[
      data interest;
        balance=100;
        do year=1 to 3;
          balance=round(balance*1.05, 0.01);
          output;
        end;
      run;
      proc sql; select balance from interest; quit;
    ]])
    assert.is_true(result.ok)
    local python=result.sql.python
    assert.matches('AGGREGATE(',python,1,true)
    assert.matches('F.explode(F.col(',python,1,true)
    assert.matches('.saveAsTable("`interest`")',python,1,true)
    assert.matches('queries.append(spark.sql(',python,1,true)
    assert.is_nil(python:find('CREATE TABLE `interest`',1,true))
  end)

  it('compacts only safe final projections and batches independent DataFrame assignments',function()
    local source=[[
      data adjusted;
        set source;
        a=x;
        b=2;
        c=a;
        rounded=round(c, 0.01);
        keep a b c rounded;
      run;
      proc sql;
        create table distinct_values as select distinct rounded from adjusted;
      quit;
    ]]
    local schema={source={{name='x',type='numeric'}}}
    local raw=compile(source,{schema_provider=schema})
    local clean=compile(source,{schema_provider=schema,spark_code_style='clean'})
    assert.is_true(raw.ok)
    assert.is_true(clean.ok)
    assert.same(raw.sql.output_manifest,clean.sql.output_manifest)
    assert.matches('`__sas_output`',raw.sql.statements[1].sql,1,true)
    assert.is_nil(clean.sql.statements[1].sql:find('`__sas_output`',1,true))
    assert.matches('CAST(',clean.sql.statements[1].sql,1,true)
    assert.matches('`__sas_output`',clean.sql.statements[2].sql,1,true)
    assert.matches('SELECT DISTINCT\n',clean.sql.statements[2].sql,1,true)
    assert.matches('.withColumns({',clean.sql.python,1,true)
    assert.matches('df.selectExpr("`x`")',clean.sql.python,1,true)
    assert.matches(' / 100.0D',clean.sql.statements[1].sql,1,true)
    assert.is_nil(clean.sql.statements[1].sql:find('TRY_DIVIDE(1D,',1,true))
  end)

  it('preserves the contents of SQL literals, names, and line comments during layout',function()
    local layout=require('sas2pyspark.transpilers.spark_layout')
    local original=[=[
SELECT 'WHERE  a,b\'c' AS `from``  column`, 'line
  FROM  two' AS b -- SELECT stays commented
FROM `work`.`source` WHERE b IS NOT NULL;
]=]
    local formatted=layout.format(original)
    assert.matches([=[ 'WHERE  a,b\'c' AS `from``  column`]=],formatted,1,true)
    assert.matches("'line\n  FROM  two'",formatted,1,true)
    assert.matches('-- SELECT stays commented\nFROM',formatted,1,true)
    assert.matches('\nWHERE b IS NOT NULL;',formatted,1,true)
  end)

  it('groups pass-through columns and lays out calculations as SQL blocks',function()
    local layout=require('sas2pyspark.transpilers.spark_layout')
    local sql=[[
SELECT `customer`, `region`, `code`,
  CASE WHEN status = 'new' THEN 'new customer' WHEN status = 'existing' THEN 'returning' ELSE 'other' END AS cohort,
  TRANSFORM(values, item -> item + 1) AS adjusted
FROM source ORDER BY customer ASC NULLS FIRST, region DESC NULLS LAST;
]]
    local formatted=layout.format(sql)
    assert.matches('`customer`, `region`, `code`,\n',formatted,1,true)
    assert.matches("\n    WHEN status = 'existing'",formatted,1,true)
    assert.matches("\n    ELSE 'other'\n  END AS cohort",formatted,1,true)
    assert.matches('item ->\n',formatted,1,true)
    assert.matches('customer ASC NULLS FIRST,\n  region DESC NULLS LAST',formatted,1,true)
    assert.equals(formatted,layout.format(formatted))
  end)

  it('writes plain clean PROC SORT projections directly and preserves BY direction',function()
    local schema={source={{name='id',type='numeric'},{name='region',type='character',length=5}}}
    for _,dialect in ipairs{'spark','pyspark'} do
      local r=compile('proc sort data=source out=sorted; by descending id region; run;',
        {schema_provider=schema,dialect=dialect,spark_code_style='clean'})
      assert.is_true(r.ok)
      local sql=r.sql.statements[1].sql
      assert.matches('CAST(`id` AS DOUBLE) AS `id`',sql,1,true)
      assert.matches('`__sas_sort_input`.`id` DESC NULLS LAST',sql,1,true)
      assert.matches("RPAD(COALESCE(`__sas_sort_input`.`region`, ' '), 5, ' ') ASC NULLS FIRST",sql,1,true)
      assert.is_nil(sql:find('`__sas_output`',1,true))
    end
  end)

  it('numbers SAS iterations after WHERE and keeps an excluded sequence hidden',function()
    local source=[[
      data out;
        set input_rows(keep=x where=(x > 0));
        if _N_ > 1;
        observation=_n_;
      run;
    ]]
    local schema={input_rows={{name='x',type='numeric'},{name='seq',type='numeric'}}}
    for _,dialect in ipairs{'spark','pyspark'} do
      local r=compile(source,{dialect=dialect,schema_provider=schema,
        observation_order={input_rows={key='seq',stable=true,unique=true,source='metadata'}}})
      assert.is_true(r.ok)
      local statement=r.sql.statements[1].sql
      local where_input=assert(statement:find('WHERE',1,true))
      local window=assert(statement:find('COUNT(*) OVER (ORDER BY',1,true))
      local subset=assert(statement:find('WHERE',window,true))
      assert.is_true(where_input<window and window<subset)
      local cols=r.sql.output_manifest.tables[1].columns
      assert.equals(2,#cols)
      assert.equals('x',cols[1].name)
      assert.equals('observation',cols[2].name)
      local unordered=compile(source,{dialect=dialect,schema_provider=schema})
      assert.is_false(unordered.ok)
      assert.equals('SEM-ORDER-REQUIRED',unordered.diagnostics[1].code)
    end
  end)

  it('rejects using _N_ inside WHERE and as an assignment destination',function()
    for _,case in ipairs{
      {'data x; set src(where=(_N_>1)); run;', 'SEM-AUTOMATIC'},
      {'data x; _N_=2; x=1; run;', 'SEM-NAME'},
    } do
      local r=compile(case[1],{schema_provider={src={{name='id',type='numeric'}}}})
      assert.is_false(r.ok)
      assert.equals(case[2],r.diagnostics[1].code)
    end
  end)

  it('resolves SQL summary COUNT separately from the SAS string function',function()
    local result=compile([[proc sql;
      select region, count(*) as orders, count(region) as named,
             count(distinct id) as distinct_orders, sum(count(region, 'A')) as letters
      from work.orders group by region;
      quit;]],{spark_profile='minio-hive',schema_provider={['work.orders']={
        {name='region',type='character',length=5},{name='id',type='numeric'},
      }}})
    assert.is_true(result.ok)
    local sql=result.sql.statements[1].sql
    assert.matches('COUNT(*)',sql,1,true)
    assert.matches('COUNT(NULLIF(RTRIM(',sql,1,true)
    assert.matches('COUNT(DISTINCT ',sql,1,true)
    assert.matches('sasrt_count(',sql,1,true)
    assert.same({'count'},result.sql.runtime_functions)
  end)

  it('uses the emitted SQL and source order in PySpark SQL fallback',function()
    local source='data t; x=42; run;\nproc sql; select x from t; quit;'
    local result=compile(source)
    assert.is_true(result.ok)
    assert.equals(2,#result.sql.statements)
    assert.equals(1,result.sql.statements[1].source_span.start_line)
    local query=result.sql.statements[2]
    assert.equals(2,query.source_span.start_line)
    local python=require('sas2pyspark.transpilers.python')
    assert.matches('queries.append(spark.sql('..python.literal(query.sql)..'))',result.sql.python,1,true)
  end)

  it('shares eligible macro-generated grouped outputs in clean Hive PySpark jobs',function()
    local source=[[
%macro summarize(region=, out=);
  proc sql;
    create table work.&out as select region, count(*) as orders
    from work.sales where region="&region" group by region;
  quit;
%mend;
%summarize(region=NORTH, out=north);
%summarize(region=SOUTH, out=south);
]]
    local options={spark_profile='minio-hive',spark_code_style='clean',
      schema_provider={['work.sales']={{name='region',type='character',length=5}}}}
    local result=compile(source,options)
    assert.is_true(result.ok)
    assert.equals(2,#result.sql.statements)
    local rendered=result.sql.python
    assert.matches('# %% Spark and MinIO connection',rendered,1,true)
    assert.matches('# %% SAS macro defaults',rendered,1,true)
    assert.matches('for target, group_value in region_targets:',rendered,1,true)
    assert.matches('grouped_rows.unpersist()',rendered,1,true)
    local _,aggregations=rendered:gsub('GROUP BY', '')
    assert.equals(1,aggregations)
    options.spark_profile='minio-delta'
    local delta=compile(source,options)
    assert.is_true(delta.ok)
    assert.matches('.groupBy(',delta.sql.python,1,true)
    assert.matches('sas.write(grouped_rows.filter(',delta.sql.python,1,true)
    assert.not_matches('spark.sql(',delta.sql.python,1,true)
    options.spark_profile='minio-hive'
    options.spark_code_style='raw'
    assert.not_matches('grouped_rows',compile(source,options).sql.python,1,true)
  end)

  it('lowers carried numeric DO loops to native Column builders in clean Delta jobs',function()
    local result=compile([[
%let rate = 0.01;
data work.schedule;
  balance=100;
  do payment=1 to 3;
    amount=round(balance/2,&rate);
    balance=round(balance-amount,&rate);
    output;
  end;
run;
]],{spark_profile='minio-delta',spark_step_functions=true})
    assert.is_true(result.ok)
    local rendered=result.sql.python
    assert.matches('def build_work_schedule_1():',rendered,1,true)
    assert.matches('def advance_',rendered,1,true)
    assert.matches('SAS.do_rows(',rendered,1,true)
    assert.matches('SAS.round(',rendered,1,true)
    assert.matches('F.lit(sql_parameters["sas_rate"])',rendered,1,true)
    assert.not_matches('spark.sql(',rendered,1,true)
  end)

  it('retains a named SQL fallback for character PROC SQL COALESCE',function()
    local result=compile("proc sql; select coalesce(' ', 'A') as letter; quit;",{spark_profile='minio-delta',spark_step_functions=true})
    assert.is_true(result.ok)
    assert.matches('def build_step_1():',result.sql.python,1,true)
    assert.matches('# Spark SQL fallback for this SAS plan.',result.sql.python,1,true)
    assert.not_matches('SAS.coalesce(',result.sql.python,1,true)
  end)

  it('reports array configurations that cannot preserve SAS state or bounds',function()
    local schema={src={{name='value',type='numeric'}}}
    for _,case in ipairs{
      {'array values[2] _temporary_; values[1]=values[1]+10;', 'SEM-ARRAY-RETAIN'},
      {'array values[2] (1 2); values[1]=2;', 'SEM-ARRAY-RETAIN'},
      {'array values[1] value; value=values[0];', 'SEM-ARRAY-INDEX'},
      {'array values[2,2]; x=values[1];', 'SEM-ARRAY'},
    } do
      local r=compile('data x; set src;\n '..case[1]..'\nrun;',{schema_provider=schema})
      assert.is_false(r.ok)
      assert.equals(case[2],r.diagnostics[1].code)
      assert.equals(2,r.diagnostics[1].span.start_line)
    end
  end)

  it('names calculated producers and renders readable SQL blocks for clean Spark output',function()
    local source=[[
      proc sql;
        select coalesce(s.rate,0) as rate,
               round(s.amount*calculated rate,.01) as tax,
               round(s.amount+calculated tax,.01) as total
        from sales as s order by tax;
      quit;
    ]]
    local schema={sales={{name='rate',type='numeric'},{name='amount',type='numeric'}}}
    for _,target in ipairs{'spark','pyspark'} do
      local result=compile(source,{schema_provider=schema,dialect=target,spark_code_style='clean'})
      assert.is_true(result.ok)
      local sql=result.sql.statements[1].sql
      local _,occurrences=sql:gsub('COALESCE%(CAST%(', '')
      assert.equals(1,occurrences)
      assert.matches('AS `calculated_rate`',sql,1,true)
      assert.matches('ORDER BY `tax`',sql,1,true)
      assert.matches('scaled_value ->',sql,1,true)
      if target=='pyspark' then
        assert.matches('"""\n',result.sql.python,1,true)
        assert.matches('PROC SQL',result.sql.python,1,true)
      end
    end
  end)

  it('keeps multiline SQL literals out of indented Python SQL blocks',function()
    local python=require('sas2pyspark.transpilers.python')
    local sql="SELECT 'first\n  second' AS x\nFROM t"
    local rendered=python.sql_string(sql,true,true)
    assert.is_nil(rendered:find('"""',1,true))
    assert.matches('first\\n',rendered,1,true)
  end)

  it('rejects overlapping PROC FORMAT ranges',function()
    local result=compile("proc format; value label 1-3='x' 3-5='y'; run;")
    assert.is_false(result.ok)
    assert.equals('SEM-PROC-FORMAT',result.diagnostics[1].code)
  end)

  it('requires a known PROC TRANSPOSE ID domain',function()
    local result=compile('proc transpose data=src out=dst; id id; var v; run;',{
      schema_provider={src={{name='id',type='numeric'},{name='v',type='numeric'}}},
    })
    assert.is_false(result.ok)
    assert.equals('SEM-TRANSPOSE-DOMAIN',result.diagnostics[1].code)
  end)
end)
