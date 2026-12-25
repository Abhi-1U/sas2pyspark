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

local compiler = require('sas2pyspark')

local schema = {
  ['work.orders']={{name='id',type='numeric'},{name='amount',type='numeric'}},
  ['work.old']={{name='id',type='numeric'}},
  ['work.new']={{name='id',type='numeric'},{name='region',type='character',length=3}},
}
local function compile(sas,opts)
  opts=opts or {}
  opts.dialect=opts.dialect or 'spark'
  opts.schema_provider=schema
  local result=compiler.transpile(sas,opts)
  local messages={}
  for _,d in ipairs(result.diagnostics) do messages[#messages+1]=d.code..' '..d.message end
  assert.is_true(result.ok,table.concat(messages,'\n'))
  return result.sql.statements
end
local function ctes(sql)
  local _,count=sql:gsub('`__sas_cte_%d+` AS %(', '')
  return count
end

describe('Spark SQL compilation',function()
  for _,module in ipairs({'sas2pyspark','sas2sql'}) do
    describe(module..' PROC SQL qualified wildcards',function()
      local function select_columns(columns)
        return require(module).transpile('proc sql; select '..columns..[[
          from work.orders t1 left join work.new t2 on t1.id=t2.id; quit;]],
          {dialect='pyspark',schema_provider=schema})
      end

      it('expands only the requested alias in schema order at its select position',function()
        local result=select_columns('T1.*, t2.region')
        assert.is_true(result.ok)
        assert.matches('SELECT `t1`.`id`, `t1`.`amount`, `t2`.`region`',result.sql.statements[1].sql,1,true)
        result=select_columns('t1.amount, t2.*')
        assert.is_true(result.ok)
        assert.matches('SELECT `t1`.`amount`, `t2`.`id`, `t2`.`region`',result.sql.statements[1].sql,1,true)
      end)

      it('rejects unknown qualifiers and duplicate output names',function()
        local result=select_columns('missing.*')
        assert.is_false(result.ok)
        assert.equals('SEM-UNBOUND',result.diagnostics[1].code)
        result=select_columns('t1.*, t2.id')
        assert.is_false(result.ok)
        assert.equals('SEM-SQL-COLUMN',result.diagnostics[1].code)
      end)
    end)
  end

  it('uses native Parquet CTAS and quotes name literals',function()
    local out=compile("data work.'copy`2024'n; set work.orders(keep=id); run;",{dialect='pyspark'})
    assert.matches('CREATE TABLE `work`.`copy``2024` USING PARQUET AS',out[1].sql,1,true)
    assert.matches('CAST(`__sas_output`.`id` AS DOUBLE) AS `id`',out[1].sql,1,true)
    out=compile('data copy;set work.orders;run;',{spark_table_provider='iceberg'})
    assert.matches('USING ICEBERG AS',out[1].sql,1,true)
  end)

  it('preserves sequential reads while compacting input and output stages',function()
    local out=compile([[data x;set work.orders;
      where amount > 0;
      amount=amount*1.1;
      fee=amount*0.02;
      keep id amount fee;
    run;]])
    assert.equals(1,ctes(out[1].sql))
    assert.matches('FROM `work`.`orders` WHERE',out[1].sql,1,true)
    out=compile('data x;set work.orders; a=amount+1; b=id+1; keep a b;run;')
    assert.equals(0,ctes(out[1].sql))
  end)

  it('leaves aligned SET and replayable OUTPUT as UNION ALL',function()
    local out=compile('data x; set work.old work.new; output; output; run;')
    assert.equals(0,ctes(out[1].sql))
    local _,unions=out[1].sql:gsub('UNION ALL','')
    assert.equals(3,unions)
    assert.matches("CAST('   ' AS STRING)",out[1].sql,1,true)
  end)

  it('emits temporal literals as SAS numbers and calendar functions in both steps',function()
    local out=compile([[
      data work.times;
        early='31dec1959:23:59:59.75'dt;
        t='1:30't;
        before=datepart(early);
        time_value=timepart(early);
        format early datetime20. t time8.;
      run;
      proc sql;
        select year('29FEB2024'd) as leap_year, hour(early) as hour_of_day
        from work.times where before < '01JAN1960'd;
      quit;
    ]])
    assert.matches('-0.25D',out[1].sql,1,true)
    assert.matches('5400D',out[1].sql,1,true)
    assert.matches('PMOD(',out[1].sql,1,true)
    assert.matches("DATE '1960-01-01'",out[2].sql,1,true)
  end)

  it('emits a grouped Spark query with a null-safe numeric join',function()
    local out=compile([[proc sql;
      select a.id, count(*) as tally
      from work.orders a inner join work.new b on a.id=b.id
      group by a.id having count(*) >= 2 order by tally desc;
      quit;]])
    local sql=out[1].sql
    assert.matches('`a`.`id` <=> `b`.`id`',sql,1,true)
    assert.matches('GROUP BY `a`.`id`',sql,1,true)
    assert.matches('ORDER BY `tally` DESC',sql,1,true)
  end)

  it('rounds to a SAS unit in counted DATA steps and PROC SQL',function()
    local statements=compile([[
      data work.schedule(keep=id year balance);
        set work.orders;
        balance=amount;
        do year=1 to 2;
          balance=round(balance * 1.05, 0.01);
          output;
        end;
      run;
      proc sql;
        select round(balance, .25) as quarter_unit format=comma14.2,
               round(balance) as whole from work.schedule;
      quit;
    ]])
    assert.matches('AGGREGATE(',statements[1].sql,1,true)
    assert.matches('TRY_DIVIDE(ABS(',statements[1].sql,1,true)
    assert.matches('CAST(0.01D AS DOUBLE)',statements[1].sql,1,true)
    local sql=statements[2].sql
    assert.matches('CAST(0.25D AS DOUBLE)',sql,1,true)
    assert.matches('CAST(1D AS DOUBLE)',sql,1,true)
    assert.matches('AS `quarter_unit`',sql,1,true)
  end)

  it('diagnoses invalid ROUND arguments and names unsupported PROC SQL calls',function()
    for _,case in ipairs{
      {'data x; y=round(); run;', 'FUNC-ARITY'},
      {"proc sql; select round(1,'bad'); quit;", 'FUNC-TYPE'},
      {'data x; y=round(1,-0.01); run;', 'FUNC-008'},
      {'proc sql; select round(1,0); quit;', 'FUNC-008'},
      {'proc sql; select unsupported(1); quit;', 'SEM-SQL-COLUMN', 'UNSUPPORTED'},
    } do
      local result=compiler.transpile(case[1],{dialect='spark'})
      assert.is_false(result.ok)
      assert.equals(case[2],result.diagnostics[1].code)
      if case[3] then assert.matches(case[3],result.diagnostics[1].message,1,true) end
    end
  end)

  it('validates row-wise argument types and reserves DISTINCT for summary calls',function()
    for _,case in ipairs{
      {'data x; y=min(); run;', 'FUNC-ARITY'},
      {"data x; y=coalesce('wrong'); run;", 'FUNC-TYPE'},
      {"proc sql; select coalesce(1,'wrong'); quit;", 'FUNC-TYPE'},
      {'proc sql; select coalescec(1); quit;', 'FUNC-TYPE'},
      {'proc sql; select min(distinct 1,2); quit;', 'FUNC-QUANTIFIER'},
      {'proc sql; select max(*,2); quit;', 'FUNC-ARITY'},
    } do
      for _,dialect in ipairs{'spark','pyspark'} do
        local result=compiler.transpile(case[1],{dialect=dialect})
        assert.is_false(result.ok)
        assert.equals(case[2],result.diagnostics[1].code)
      end
    end
  end)

  it('keeps row-wise extrema and SQL aggregates distinct in the same query',function()
    local sas=[[
      data capped; set work.orders; cap=min(amount,2); run;
      proc sql;
        select id, max(min(amount,2)) as group_max from work.orders group by id;
        select min(amount,2) as cap, coalesce(sum(amount),0) as total from work.orders;
      quit;
    ]]
    for _,dialect in ipairs{'spark','pyspark'} do
      local out=compile(sas,{dialect=dialect})
      assert.matches('LEAST(CAST(',out[1].sql,1,true)
      assert.matches('MAX((LEAST(',out[2].sql,1,true)
      assert.matches('SUM(`amount`) OVER ()',out[3].sql,1,true)
    end
  end)

  it('preserves detail rows for grouped and global remerge in both Spark dialects',function()
    for _,dialect in ipairs{'spark','pyspark'} do
      local out=compile([[proc sql;
        select id, sum(amount) as total from work.orders;
        select amount, count(distinct amount) as tally from work.orders group by id;
        quit;]],{dialect=dialect})
      assert.matches('SUM(`amount`) OVER ()',out[1].sql,1,true)
      assert.matches('SIZE(COLLECT_SET(`amount`) OVER (PARTITION BY `id`))',out[2].sql,1,true)
    end
  end)

  it('lowers counted DO through the public Spark compiler',function()
    local out=compile([[data x;
      set work.orders;
      do i=1 to id;
        output;
      end;
    run;]])
    assert.matches('SEQUENCE(',out[1].sql,1,true)
    assert.matches('LATERAL VIEW EXPLODE(',out[1].sql,1,true)
  end)

  it('expands independent iterations and omits dead SSA values and literal bound checks',function()
    local statements=compile([[
      data work.months(keep=i x) work.days(keep=i j y);
        set work.orders;
        unused=1234567;
        if 1;
        do i=-1 to -3 by -1;
          x=amount+i;
          unused=i*1234567;
          output work.months;
          do j=1 to id;
            y=x*j;
            if j>1 then output work.days;
          end;
        end;
      run;
    ]],{spark_loop_strategy='auto'})
    for _,statement in ipairs(statements) do
      local sql=statement.sql
      assert.matches('SEQUENCE(-1L, -3L, -1L)',sql,1,true)
      assert.is_nil(sql:find('AGGREGATE(',1,true))
      assert.is_nil(sql:find('1234567',1,true))
      assert.is_nil(sql:find('Invalid SAS DO increment',1,true))
    end
    assert.matches('Invalid SAS DO stop',statements[2].sql,1,true)
  end)

  it('uses the fold for carried values, inherited snapshots and scalar loop exit state',function()
    for _,source in ipairs{
      [[data x; set work.orders; do i=1 to 2; amount=amount+i; output; end; run;]],
      [[data x(keep=i j x); do i=1 to 3; x=0;
            do j=1 to 2; output; x=j; end; end; run;]],
      [[data x; do i=1 to 2; x=i; end; after=i+x; run;]],
    } do
      local out=compile(source,{spark_loop_strategy='auto'})
      assert.matches('AGGREGATE(',out[1].sql,1,true)
    end
  end)

  it('requires explicit Iceberg replacement and still applies output descriptors',function()
    local source=[[data work.result; set work.orders; run;
      proc sql; create table work.counts as select count(*) as n from work.result; quit;]]
    local out=compile(source,{spark_table_provider='iceberg',spark_output_policy='replace'})
    for _,statement in ipairs(out) do
      assert.matches('CREATE OR REPLACE TABLE',statement.sql,1,true)
      assert.matches('USING ICEBERG',statement.sql,1,true)
      assert.matches('AS DOUBLE)',statement.sql,1,true)
    end
    assert.has_error(function()
      compiler.new({dialect='spark',spark_output_policy='replace'})
    end)
  end)

  it('keeps explicitly reset sums local to the individual observation',function()
    local source=[[
      data forecast;
        set work.orders;
        projected=amount;
        do yr=1 to 5 while (projected<2000);
          projected=round(projected*1.15,0.01);
        end;
        steps=0;
        do k=10 to 1 by -3;
          steps+k;
        end;
      run;
    ]]
    local r=compiler.transpile(source,{dialect='pyspark',schema_provider=schema,
      spark_temporal_mode='native',spark_lazy_work=true,standalone=true,fail_on_incomplete=true})
    assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
    local code=r.sql.python
    assert.matches('can_leave=True',code,1,true)
    assert.is_nil(code:find('collect_list',1,true))
    assert.is_nil(code:find('sas_runtime',1,true))
    assert.is_nil(code:find('addPyFile',1,true))
  end)

  it('carries implicit loop sums in verified order, including a reset and OUTPUT',function()
    local source=[[
      data history;
        set work.orders;
        retain running 10;
        if id=3 then running=0;
        do k=1 to 3 until (running>=5000);
          if k=2 then continue;
          running+amount;
          output;
        end;
      run;
    ]]
    local opts={observation_order={key='id',stable=true,unique=true,source='metadata'}}
    local sql=compile(source,opts)[1].sql
    assert.matches('COLLECT_LIST(',sql,1,true)
    assert.matches('ORDER BY `id` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW',sql,1,true)
    assert.matches('LATERAL VIEW EXPLODE',sql,1,true)
  end)

  it('rejects unordered carried sums, invalid targets and nonnumeric addends',function()
    for _,case in ipairs{
      {'set work.orders; do i=1 to 2; counter+1; end;','SEM-ORDER-REQUIRED'},
      {'do i=1 to 2; i+1; end;','SEM-SUM-WRITES'},
      {'length t $3; do i=1 to 2; t+i; end;','SEM-SUM-TYPE'},
      {"do i=1 to 2; t+'bad'; end;",'SEM-SUM-TYPE'},
    } do
      local r=compiler.transpile('data out; '..case[1]..' run;',{dialect='pyspark',schema_provider=schema})
      assert.is_false(r.ok,case[1])
      assert.equals(case[2],r.diagnostics[1].code,case[1])
    end
  end)

  it('uses the source sequence and an explicit ROWS frame for a SAS sum statement',function()
    local result=compiler.transpile('data w; set work.events; total+amount; run;',{
      dialect='pyspark',schema_provider={['work.events']={
        {name='obs_seq',type='numeric'},{name='amount',type='numeric'}
      }},
      observation_order={key='obs_seq',stable=true,unique=true,source='metadata'},
    })
    assert.is_true(result.ok)
    assert.matches('SUM(COALESCE(CAST(`amount` AS DOUBLE), 0D)) OVER (ORDER BY `obs_seq` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)',
      result.sql.statements[1].sql,1,true)
  end)

  it('diagnoses missing order and invalid accumulator writes',function()
    local schema={['work.events']={
      {name='obs_seq',type='numeric'},{name='region',type='character',length=2},
      {name='customer',type='numeric'},{name='amount',type='numeric'},
    }}
    local known={key='obs_seq',stable=true,unique=true,source='metadata'}
    for _,case in ipairs{
      {'total+amount;',nil,'SEM-ORDER-REQUIRED'},
      {'by region customer; fc=first.customer;',known,'SEM-BY-SORT'},
      {'by region notsorted; fc=first.region;',nil,'SEM-ORDER-REQUIRED'},
      {'total+amount; total=10;',known,'SEM-SUM-WRITES'},
      {'if amount>0 then total=2; if amount>1; total+amount;',known,'SEM-SUM-RESET'},
    } do
      local result=compiler.transpile('data out; set work.events; '..case[1]..' run;',{
        dialect='spark',schema_provider=schema,observation_order=case[2],
      })
      assert.is_false(result.ok)
      assert.is_nil(result.sql)
      assert.equals(case[3],result.diagnostics[1].code)
    end
  end)

  it('groups sum and rounded RETAIN resets and sorts with an excluded sequence',function()
    local source=[[
      proc sort data=src out=ordered; by id seq; run;
      data totals;
        set ordered;
        by id;
        length counter total 8;
        retain total 0;
        if first.id then do;
          counter=0;
          total=0;
        end;
        counter+1;
        total=round(total+amount,0.01);
      run;
      proc sort data=src(keep=id amount) out=firsts nodupkey; by id; run;
    ]]
    local schema={src={{name='seq',type='numeric'},{name='id',type='numeric'},{name='amount',type='numeric'}}}
    for _,target in ipairs{'spark','pyspark'} do
      local result=compiler.transpile(source,{dialect=target,schema_provider=schema,
        observation_order={src={key='seq',stable=true,unique=true,source='metadata'}}})
      assert.is_true(result.ok)
      assert.matches('COLLECT_LIST(NAMED_STRUCT(',result.sql.statements[2].sql,1,true)
      assert.matches('`__sas_sort_input`.`seq` ASC',result.sql.statements[3].sql,1,true)
      assert.equals(2,#result.sql.output_manifest.tables[3].columns)
    end
  end)

  it('requires unique right BY keys and sorted MERGE inputs',function()
    local id={name='id',type='numeric'}
    local amount={name='amount',type='numeric'}
    local opts={dialect='spark',schema_provider={['work.l']={id,amount},['work.r']={id}}}
    local source='data out; merge work.l(in=fromleft) work.r; by id; if fromleft; run;'
    opts.observation_order={['work.r']={sorted_by={'id'}}}
    local result=compiler.transpile(source,opts)
    assert.equals('SEM-MERGE-UNIQUE',result.diagnostics[1].code)
    opts.observation_order['work.r'].unique_by={'id'}
    result=compiler.transpile(source,opts)
    assert.equals('SEM-BY-SORT',result.diagnostics[1].code)
    opts.observation_order['work.l']={sorted_by={'id'}}
    result=compiler.transpile(source,opts)
    assert.is_true(result.ok)
    assert.matches(' LEFT JOIN ',result.sql.statements[1].sql,1,true)
  end)

  it('diagnoses unsupported loop controls, incompatible CASE types and unknown intervals',function()
    for _,source in ipairs{
      'data x; do i=1 to 3 by 0; output; end; run;',
      'data x; do i=1 to 3; i=2; output; end; run;',
      'data x; do while (1); output; end; run;',
      'proc sql; select case id when 1 then 2 else "other" end from work.orders; quit;',
      "data t;x=intnx('month2.3','01jan2024'd,1);run;",
      "data t;x=year('01jan2024:01:02:03'dt);run;",
    } do
      local result=compiler.transpile(source,{dialect='spark',schema_provider=schema})
      assert.is_false(result.ok)
      assert.is_nil(result.sql)
    end
  end)
end)
