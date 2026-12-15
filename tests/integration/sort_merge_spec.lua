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

local function num(name) return {name=name,type='numeric'} end
local function char(name,length) return {name=name,type='character',length=length} end

local function options(dialect)
  return {dialect=dialect or 'spark',schema_provider={
    ['fd.applications']={num('Deposit_ID'),num('Client_ID'),num('Principal')},
    ['fd.customers']={num('Customer_ID'),char('Customer_Name',40)},
  },observation_order={['fd.customers']={unique_by={'Customer_ID'}}}}
end

local function compile(source,opts)
  local result=compiler.transpile(source,opts or options())
  local messages={}
  for _,d in ipairs(result.diagnostics) do messages[#messages+1]=d.code..' '..d.message end
  assert.is_true(result.ok,table.concat(messages,'\n'))
  return result
end

local function rejects(source,code,opts)
  local result=compiler.transpile(source,opts or options())
  assert.is_false(result.ok)
  assert.is_nil(result.sql)
  local codes={}
  for _,d in ipairs(result.diagnostics) do codes[#codes+1]=d.code end
  assert.is_true(result.diagnostics[1]~=nil and
    table.concat(codes,' '):find(code,1,true)~=nil,table.concat(codes,' '))
end

local function names(columns)
  local result={}
  for i,col in ipairs(columns) do result[i]=col.name end
  return result
end

describe('Spark SET character widths',function()
  local schema={
    sparse={num('id')},
    small={num('id'),char('city',2)},
    large={char('CITY',10),num('id')},
    incompatible={num('city')},
  }
  for _,module in ipairs{'sas2pyspark','sas2sql'} do
    for _,dialect in ipairs{'spark','pyspark'} do
      local function stack(body)
        return require(module).transpile('data want; '..body..' run;',
          {dialect=dialect,schema_provider=schema})
      end
      local function check_width(result,width)
        assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
        for _,field in ipairs(result.sql.output_manifest.tables[1].columns) do
          if field.name:lower()=='city' then
            assert.equals(width,field.sas.length)
            return
          end
        end
        error('Missing city column')
      end

      it('uses the first contributing width and warns on truncation in '..module..' '..dialect,function()
        local result=stack('set sparse small large;')
        check_width(result,2)
        assert.equals(1,#result.diagnostics)
        local diagnostic=result.diagnostics[1]
        assert.equals('SEM-SET-TRUNCATION',diagnostic.code)
        assert.equals('warning',diagnostic.severity)
        assert.matches('large.CITY from 10 to 2 bytes',diagnostic.message,1,true)
        assert.matches('OCTET_LENGTH',result.sql.statements[1].sql,1,true)
        local reversed=stack('set large small;')
        check_width(reversed,10)
        assert.equals(0,#reversed.diagnostics)
      end)

      it('honors declared SET widths and rejects type conflicts in '..module..' '..dialect,function()
        local result=stack('length city $12; set small large sparse;')
        check_width(result,12)
        assert.equals(0,#result.diagnostics)
        check_width(stack('length city $2; set small;'),2)
        check_width(stack('length city $3; set large;'),3)
        local conflict=stack('set small incompatible;')
        assert.is_false(conflict.ok)
        assert.equals('SEM-SET',conflict.diagnostics[1].code)
      end)
    end
  end
end)

describe('Spark shared MERGE staging',function()
  it('stages an eligible prefix once and cleans it up after the two writes',function()
    local opts=options()
    opts.spark_stage_run_id='test123'
    opts.observation_order['fd.applications']={sorted_by={'Client_ID'}}
    opts.observation_order['fd.customers'].sorted_by={'Customer_ID'}
    local result=compile([[
      data FD.Accepted(keep=Deposit_ID) FD.Rejected(keep=Deposit_ID reason);
        length reason $12;
        merge FD.Applications(rename=(Client_ID=Customer_ID) in=a) FD.Customers(in=b);
        by Customer_ID;
        if a;
        if b then output FD.Accepted;
        else do; reason='Unknown'; output FD.Rejected; end;
      run;
    ]],opts)
    local statements=result.sql.statements
    assert.equals(4,#statements)
    assert.equals('stage_create',statements[1].kind)
    assert.matches('CREATE TABLE `FD`.`__sas_stage_test123_1`',statements[1].sql,1,true)
    assert.matches(' LEFT JOIN ',statements[1].sql,1,true)
    for i=2,3 do
      assert.matches('`FD`.`__sas_stage_test123_1`',statements[i].sql,1,true)
      assert.is_nil(statements[i].sql:find(' JOIN ',1,true))
    end
    assert.equals('DROP TABLE `FD`.`__sas_stage_test123_1`;',statements[4].sql)
    assert.equals(2,#result.sql.output_manifest.tables)
  end)
end)

local sort_applications=[[
  proc sort
      data=FD.Applications(rename=(Client_ID=Customer_ID))
      out=FD.Applications_By_Customer;
    by Customer_ID descending Deposit_ID;
  run;
]]

local prepare_deposits=sort_applications..[[
  proc sort data=FD.Customers out=FD.Customers_By_ID;
    by Customer_ID;
  run;

  data FD.Deposits(drop=Reject_Reason)
       FD.Rejected(keep=Deposit_ID Customer_ID Reject_Reason);
    length Deposit_ID Customer_ID 8 Customer_Name $40
           Principal Maturity_Value 8 Reject_Reason $32;
    merge FD.Applications_By_Customer(in=application)
          FD.Customers_By_ID(in=customer keep=Customer_ID Customer_Name);
    by Customer_ID;
    if application;

    if not customer then Reject_Reason='Unknown customer';
    else if Principal <= 0 then Reject_Reason='Invalid principal';
    else Reject_Reason=' ';

    if Reject_Reason = ' ' then do;
      Maturity_Value=Principal+100;
      output FD.Deposits;
    end;
    else output FD.Rejected;
  run;
]]

describe('PROC SORT and matched DATA steps',function()
  it('emits a plain numeric sort through the public API for each dialect',function()
    local source='proc sort data=FD.Customers out=FD.Sorted; by Customer_ID; run;'
    for _,dialect in ipairs{'spark','pyspark','postgres','postgresql','sqlserver','oracle','snowflake'} do
      local result=compile(source,options(dialect))
      assert.equals(1,#result.sql.statements)
      assert.matches('ORDER BY CASE WHEN',result.sql.statements[1].sql,1,true)
      assert.matches(';$',result.sql.statements[1].sql)
      assert.equals('Sort',result.optimized_ir.subgraphs[1].roots[1].input.kind)
    end
  end)

  it('sorts by the renamed input key and preserves SAS numeric missing ordering',function()
    local result=compile(sort_applications..[[
      data FD.Copy; set FD.Applications_By_Customer; run;
    ]])
    local sql=result.sql.statements[1].sql
    assert.matches('`Client_ID` AS `Customer_ID`',sql,1,true)
    assert.matches('`Client_ID` IS NULL THEN 0 ELSE 1 END ASC',sql,1,true)
    assert.matches('`Deposit_ID` IS NULL THEN 0 ELSE 1 END DESC',sql,1,true)
    assert.same({'Deposit_ID','Customer_ID','Principal'},names(result.semantic.steps[2].final_versions))
  end)

  it('supports output projection and character sort keys in Spark SQL',function()
    local result=compile([[
      proc sort data=FD.Customers out=FD.Names(keep=Customer_Name rename=(Customer_Name=Full_Name));
        by Customer_Name descending Customer_ID;
      run;
      data FD.Copy; set FD.Names; run;
    ]])
    local sql=result.sql.statements[1].sql
    assert.matches("RPAD(COALESCE(`__sas_sort_input`.`Customer_Name`, ' '), 40, ' ')",sql,1,true)
    assert.matches('SELECT `Customer_Name` AS `Full_Name` FROM',sql,1,true)
    assert.same({'Full_Name'},names(result.semantic.steps[2].final_versions))
  end)

  it('routes applications using both IN flags, mixed LENGTH, and branch OUTPUT',function()
    local result=compile(prepare_deposits)
    local statements=result.sql.statements
    assert.equals(4,#statements)
    local step=result.semantic.steps[3]
    assert.same({'Deposit_ID','Customer_ID','Customer_Name','Principal','Maturity_Value','Reject_Reason'},
      names(step.final_versions))
    assert.equals(40,step.final_versions[3].attributes.length)
    assert.equals(8,step.final_versions[5].attributes.length)
    assert.equals(32,step.final_versions[6].attributes.length)
    local roots=result.ir.subgraphs[3].roots
    assert.same({'Deposit_ID','Customer_ID','Customer_Name','Principal','Maturity_Value'},names(roots[1].input.columns))
    assert.same({'Deposit_ID','Customer_ID','Reject_Reason'},names(roots[2].input.columns))
    assert.matches(' LEFT JOIN ',statements[3].sql,1,true)
    assert.matches('CASE WHEN `r`.',statements[4].sql,1,true)
    assert.matches('Unknown customer',statements[4].sql,1,true)
    assert.matches('Invalid principal',statements[4].sql,1,true)
  end)

  it('allows a right-only IN flag to filter a full match merge',function()
    local opts=options()
    opts.observation_order={
      ['fd.applications']={sorted_by={'Client_ID'}},
      ['fd.customers']={sorted_by={'Customer_ID'},unique_by={'Customer_ID'}},
    }
    local result=compile([[
      data FD.Enriched;
        merge FD.Applications(rename=(Client_ID=Customer_ID))
              FD.Customers(in=found);
        by Customer_ID;
        if found;
        copy=found;
      run;
    ]],opts)
    assert.matches(' FULL OUTER JOIN ',result.sql.statements[1].sql,1,true)
    assert.same({'Deposit_ID','Customer_ID','Principal','Customer_Name','copy'},
      names(result.semantic.steps[1].final_versions))
  end)

  it('keeps OUTPUT snapshots and freezes IF selection across changes to its inputs',function()
    local result=compile([[
      data FD.Snapshots;
        length id value 8 label $4;
        id=1;
        if id then do;
          output;
          id=0;
          value=2;
          output;
        end;
        else do;
          value=3;
          output;
        end;
      run;
    ]])
    local roots=result.ir.subgraphs[1].roots
    assert.equals(3,#roots)
    assert.equals(roots[1].guard.version_id,roots[2].guard.version_id)
    assert.equals(roots[1].guard.version_id,roots[3].guard.operand.version_id)
    assert.not_equals(roots[1].input.columns[1].version_id,roots[2].input.columns[1].version_id)
    assert.not_equals(roots[1].input.columns[2].version_id,roots[2].input.columns[2].version_id)
    assert.same({'id','value','label'},names(roots[2].input.columns))
  end)

  it('supports assignment and OUTPUT in conditional groups inside a counted DO',function()
    local result=compile([[
      data FD.Snapshots(keep=i value);
        do i=1 to 3;
          if i > 1 then do; value=i*10; output; end;
          else do; value=0; output; end;
        end;
      run;
    ]])
    assert.matches('AGGREGATE(',result.sql.statements[1].sql,1,true)
    assert.matches('LATERAL VIEW EXPLODE(',result.sql.statements[1].sql,1,true)
  end)

  it('still requires trusted uniqueness and rejects ambiguous flags or storage conversion',function()
    local opts=options()
    opts.observation_order={}
    rejects(prepare_deposits,'SEM-MERGE-UNIQUE',opts)
    rejects(prepare_deposits:gsub('in=customer','in=application'),'SEM-MERGE-IN')
    rejects('data x; length Customer_Name 8; set FD.Customers; run;','SEM-LENGTH')
    rejects('data x; length a 4; a=1; run;','SEM-LENGTH')
  end)

  it('can validate Spark MERGE keys at execution when catalog metadata is unavailable',function()
    local opts=options()
    opts.observation_order={}
    opts.check_merge_uniqueness=true
    local result=compile(prepare_deposits,opts)
    for i=3,4 do
      local sql=result.sql.statements[i].sql
      assert.matches('HAVING COUNT(*) > 1',sql,1,true)
      assert.matches('RAISE_ERROR(\'Duplicate SAS MERGE BY key in FD.Customers_By_ID\')',sql,1,true)
    end
    opts.observation_order=options().observation_order
    result=compile(prepare_deposits,opts)
    assert.is_nil(result.sql.statements[3].sql:find('RAISE_ERROR',1,true))
  end)

  it('uses SAS character and numeric MISSING with fuzzed INT through Spark',function()
    local result=compile([[
      data FD.Accepted FD.Rejected;
        length reason $32;
        set FD.Applications;
        if missing(Principal) then reason='Missing principal';
        else if Principal ne int(Principal) then reason='Invalid amount';
        if missing(reason) then output FD.Accepted;
        else output FD.Rejected;
      run;
    ]])
    assert.matches('RTRIM(COALESCE',result.sql.statements[1].sql,1,true)
    assert.matches('<= 1E-12D',result.sql.statements[2].sql,1,true)
    rejects('data x; y=int(\'bad\'); run;','FUNC-TYPE')
    rejects('data x; y=missing(); run;','FUNC-ARITY')
  end)

  it('uses the same logical order for either in-place spelling',function()
    for _,target in ipairs{'spark','pyspark'} do
      for _,out in ipairs{'',' out=fd.customers'} do
        local sort='proc sort data=FD.Customers'..out..'; by descending Customer_ID; run;'
        local result=compile(sort,options(target))
        assert.equals(0,#result.sql.statements)
        assert.equals(0,#result.sql.output_manifest.tables)
        assert.equals('SEM-SORT-LOGICAL',result.diagnostics[1].code)
        local job=compile(sort..'data copy; set FD.Customers; position=_n_; run;',options(target))
        assert.equals(1,#job.sql.statements)
        assert.matches('`Customer_ID` DESC',job.sql.statements[1].sql,1,true)
      end
    end
  end)

  it('sorts a prior output repeatedly without creating a second copy',function()
    local opts=options()
    opts.observation_order.stage={key='Deposit_ID',stable=true,unique=true,source='metadata'}
    local result=compile([[
      data stage; set FD.Applications; run;
      proc sort data=stage out=WORK.stage; by descending Principal; run;
      proc sort data=stage; by Client_ID; run;
      data result; set stage; position=_n_; run;
    ]],opts)
    assert.equals(2,#result.sql.statements)
    assert.equals(2,#result.sql.output_manifest.tables)
    local sql=result.sql.statements[2].sql
    assert.matches('ORDER BY `Client_ID`, `Principal` DESC, `Deposit_ID`',sql,1,true)
  end)

  it('retains a renamed input sequence through SET copies and private sort columns',function()
    for _,target in ipairs{'spark','pyspark'} do
      local opts=options(target)
      opts.observation_order['fd.applications']={key='Deposit_ID',stable=true,unique=true,source='metadata'}
      local result=compile([[
        data stage(rename=(Deposit_ID=ordinal)); set FD.Applications; run;
        proc sort data=stage; by descending Client_ID; run;
        data copied; set stage; if Principal>0; run;
        data heads; set copied(keep=Client_ID Principal);
          by descending Client_ID; if first.Client_ID;
        run;
      ]],opts)
      assert.equals(3,#result.sql.statements)
      assert.matches('ORDER BY `Client_ID` DESC, `ordinal`',result.sql.statements[3].sql,1,true)
      assert.same({'Client_ID','Principal'},names(result.sql.output_manifest.tables[3].columns))
    end
  end)

  it('discards sequence evidence when the key changes, disappears or rows multiply',function()
    local opts=options()
    opts.observation_order['fd.applications']={key='Deposit_ID',stable=true,unique=true,source='metadata'}
    for _,change in ipairs{'Deposit_ID=0;', 'drop Deposit_ID;', 'output; output;'} do
      rejects('data stage; set FD.Applications; '..change..[[
        run; proc sort data=stage out=stage; by Client_ID; run;
        data numbered; set stage; position=_n_; run;
      ]],'SEM-ORDER-REQUIRED',opts)
    end
  end)

  it('requires a tie breaker for order-sensitive reads of nonunique keys',function()
    rejects([[
      proc sort data=FD.Applications; by Client_ID; run;
      data result; set FD.Applications; position=_n_; run;
    ]],'SEM-ORDER-REQUIRED')
  end)

  it('routes in-place deduplication to replacement-capable profiles only',function()
    local source='proc sort data=FD.Customers nodupkey dupout=FD.Dups;by Customer_Name;run;'
    rejects(source,'SEM-SORT-REPLACE')
    local opts=options('pyspark')
    opts.observation_order['fd.customers']={key='Customer_ID',unique=true,stable=true,source='metadata'}
    opts.spark_profile='minio-hive'
    rejects(source,'SEM-SORT-REPLACE',opts)
    opts.spark_profile='minio-delta'
    local result=compile(source,opts)
    assert.equals('FD.Dups',result.sql.statements[1].write_target)
    assert.equals('FD.Customers',result.sql.statements[2].write_target)
    local job=result.sql.python
    assert.is_true(job:find('sas.write(duplicate_rows',1,true)<job:find('sas.write(kept_rows',1,true))
    opts.spark_profile=nil
    opts.spark_table_provider='iceberg'
    opts.spark_output_policy='replace'
    local sql=compile(source,opts).sql.statements
    assert.matches('CREATE OR REPLACE TABLE `FD`.`Dups` USING ICEBERG',sql[1].sql,1,true)
    assert.matches('CREATE OR REPLACE TABLE `FD`.`Customers` USING ICEBERG',sql[2].sql,1,true)
  end)

  it('rejects unsafe PROC SORT forms and unresolved sort keys',function()
    rejects('proc sort data=FD.Customers(drop=Customer_Name); by Customer_ID; run;','SEM-SORT-PROJECTION')
    rejects('proc sort data=FD.Customers out=FD.Customers(keep=Customer_ID); by Customer_ID; run;','SEM-SORT-PROJECTION')
    rejects('proc sort data=FD.Customers; by Customer_ID; run;','SEM-SORT-OPTION',options('postgres'))
    rejects('proc sort data=FD.Customers out=FD.Customers; by Customer_ID; run;','SEM-OVERWRITE',options('postgres'))
    rejects('proc sort data=FD.Customers out=FD.Sorted nodupkey; by Customer_ID; run;','SEM-ORDER-REQUIRED')
    rejects('proc sort data=FD.Customers out=FD.Sorted; by Missing_Key; run;','SEM-SORT-BY')
  end)
end)
