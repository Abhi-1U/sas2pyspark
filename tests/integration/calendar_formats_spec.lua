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

local schema={
  ['fd.deposits']={{name='Open_Date',type='numeric'},{name='Maturity_Date',type='numeric'},
    {name='Customer_ID',type='numeric'},{name='Principal',type='numeric'},
    {name='Customer_Name',type='character',length=40}},
}

local function compile(source,dialect)
  local result=compiler.transpile(source,{dialect=dialect or 'spark',schema_provider=schema})
  local messages={}
  for _,d in ipairs(result.diagnostics) do messages[#messages+1]=d.code..' '..d.message end
  assert.is_true(result.ok,table.concat(messages,'\n'))
  return result
end

describe('SAS formats and calendar compilation',function()
  it('carries PROC SQL display formats into a subsequent input schema',function()
    local result=compile([[
      proc sql;
        create table FD.Formatted as
        select Open_Date format=date9., Principal as Amount format=comma14.2,
               Customer_Name format=$char40., Customer_ID format=8.
        from FD.Deposits;
      quit;
      data FD.Copy; set FD.Formatted; run;
    ]],'postgres')
    local cols=result.semantic.steps[2].final_versions
    assert.equals('date9.',cols[1].attributes.format)
    assert.equals('comma14.2',cols[2].attributes.format)
    assert.equals('$char40.',cols[3].attributes.format)
    assert.equals('8.',cols[4].attributes.format)
    assert.equals('numeric',cols[1].type.kind)
    assert.is_nil(result.sql.statements[1].sql:find('FORMAT=',1,true))
  end)

  for _,module in ipairs{'sas2pyspark','sas2sql'} do
    it('preserves computed column formats on either side of AS in '..module,function()
      local result=require(module).transpile([[
        proc sql;
          create table FD.Formatted as
          select Principal*2 as Amount format=comma14.2,
                 Open_Date+1 as 'Next Day'n FORMAT date9.,
                 case when Principal>0 then 'yes' else 'no' end format=$3. as Flag,
                 Customer_ID format
          from FD.Deposits;
        quit;
        data FD.Copy; set FD.Formatted; run;
      ]],{dialect='pyspark',schema_provider=schema})
      assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
      for _,table in ipairs(result.sql.output_manifest.tables) do
        local cols=table.columns
        assert.equals('Amount',cols[1].name)
        assert.equals('comma14.2',cols[1].sas.format)
        assert.equals('DOUBLE',cols[1].spark_type)
        assert.equals('Next Day',cols[2].name)
        assert.equals('date9.',cols[2].sas.format)
        assert.equals('Flag',cols[3].name)
        assert.equals('$3.',cols[3].sas.format)
        assert.equals('STRING',cols[3].spark_type)
        assert.equals('format',cols[4].name)
      end
      assert.equals(2,#result.sql.output_manifest.tables)
    end)
  end

  it('groups by the computed alias with formats and summary aggregates',function()
    local result=compile([[
      proc sql;
        select Customer_ID + 1 as Bucket format=8.2, count(*) as Count format=best.,
               sum(Principal) as Total format=comma14.2
        from FD.Deposits
        group by calculated Bucket;
      quit;
    ]])
    local cols=result.semantic.steps[1].plan.columns
    assert.equals('8.2',cols[1].attributes.format)
    assert.equals('best.',cols[2].attributes.format)
    local sql=result.sql.statements[1].sql
    assert.matches('GROUP BY (CAST(`Customer_ID` AS DOUBLE) + 1D)',sql,1,true)
    assert.matches('COUNT(*) AS `Count`',sql,1,true)
    assert.matches(';$',sql)
  end)

  it('orders detail rows for GROUP BY CALCULATED without a summary',function()
    local source=[[
      proc sql;
        select Customer_ID+1 as Bucket format=8., Principal
        from FD.Deposits group by calculated Bucket %s;
      quit;
    ]]
    local inferred=compile(source:format('')).sql.statements[1].sql
    assert.matches('ORDER BY `Bucket` ASC',inferred,1,true)
    assert.is_nil(inferred:find('GROUP BY',1,true))
    local explicit=compile(source:format('order by Bucket desc')).sql.statements[1].sql
    assert.matches('ORDER BY `Bucket` DESC',explicit,1,true)
  end)

  it('compiles a calendar with nested outputs, grouped FORMAT and SAS weekday checks',function()
    local result=compile([[
      proc sql;
        create table FD.Bounds as
        select intnx('month',min(Open_Date),0,'b') as First_Month format=date9.,
               intnx('month',max(Maturity_Date),0,'b') as Last_Month format=date9.
        from FD.Deposits;
      quit;
      data FD.Months(keep=Month_Start Month_End Days_In_Month)
           FD.Days(keep=Month_Start Calendar_Date Day_Of_Week Day_Type);
        length Month_Start Month_End Days_In_Month Calendar_Date Day_Of_Week 8 Day_Type $7;
        set FD.Bounds;
        format Month_Start Month_End Calendar_Date date9. Day_Type $char7.;
        if nmiss(First_Month,Last_Month)=0;
        do Month_Offset=0 to intck('month',First_Month,Last_Month);
          Month_Start=intnx('month',First_Month,Month_Offset,'b');
          Month_End=intnx('month',Month_Start,0,'e');
          Days_In_Month=day(Month_End);
          output FD.Months;
          do Calendar_Date=Month_Start to Month_End;
            Day_Of_Week=weekday(Calendar_Date);
            if Day_Of_Week in (1 7) then Day_Type='Weekend';
            else Day_Type='Weekday';
            output FD.Days;
          end;
        end;
      run;
    ]])
    assert.equals(3,#result.sql.statements)
    local roots=result.ir.subgraphs[2].roots
    assert.equals('date9.',roots[1].input.columns[1].attributes.format)
    assert.equals('date9.',roots[1].input.columns[2].attributes.format)
    assert.equals('date9.',roots[2].input.columns[2].attributes.format)
    assert.equals('$char7.',roots[2].input.columns[4].attributes.format)
    assert.matches('DATEDIFF(TRUNC(',result.sql.statements[1].sql,1,true)
    assert.is_nil(result.sql.statements[1].sql:find('FLOOR(CAST(0D AS DOUBLE))',1,true))
    assert.matches('DAYOFWEEK(',result.sql.statements[3].sql,1,true)
    assert.matches('IS NULL THEN 1 ELSE 0 END)',result.sql.statements[3].sql,1,true)
    assert.matches('<=> 7D',result.sql.statements[3].sql,1,true)
  end)

  it('accepts quiet INPUT informats in DATA steps and SELECT expressions',function()
    local source=[[
      data work.clean(keep=id amount) work.rejects(keep=id);
        set FD.Deposits;
        id=input(strip(Customer_Name), ?? best12.);
        amount=input(compress(Customer_Name,'$,'), ?best32.);
        if missing(id) then output work.rejects;
        else output work.clean;
      run;
      proc sql;
        create table work.parsed as
        select input(strip(Customer_Name), ??yymmdd10.) as opened format=date9.,
               input(Customer_Name, ? best12.) as id from FD.Deposits;
      quit;
    ]]
    for _,dialect in ipairs{'spark','pyspark'} do
      local quiet=compile(source,dialect)
      local plain=compile((source:gsub('%?+', '')),dialect)
      assert.equals(3,#quiet.sql.statements)
      for i,stmt in ipairs(quiet.sql.statements) do
        assert.equals(plain.sql.statements[i].sql,stmt.sql)
      end
    end
  end)

  it('fits character SELECT items and carries their lengths and formats into the next step',function()
    local source=[[
      proc sql;
        create table work.enriched as
        select coalescec(Customer_Name, 'Unknown') as Branch_Name length=30,
               Customer_Name length=10 format=$char10. as Region,
               Principal length=8, Open_Date format=date9.
        from FD.Deposits;
      quit;
      data work.copy; set work.enriched; run;
    ]]
    local r=compiler.transpile(source,{dialect='pyspark',spark_fidelity='idiomatic',schema_provider=schema})
    assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
    local cols=r.semantic.steps[2].final_versions
    assert.equals(30,cols[1].type.length)
    assert.equals(10,cols[2].type.length)
    assert.equals('$char10.',cols[2].attributes.format)
    assert.equals('date9.',cols[4].attributes.format)
    assert.matches('SAS.coalescec(',r.sql.python,1,true)
    assert.matches('SAS.char_pad(',r.sql.python,1,true)
    compile(source,'spark')
    local other=compiler.transpile('proc sql; select Customer_Name length=10 from FD.Deposits; quit;',
      {dialect='postgres',schema_provider=schema})
    assert.is_false(other.ok)
    assert.equals('SEM-SQL-LENGTH',other.diagnostics[1].code)
  end)

  it('rejects bad formats, invalid calculated aliases, and character NMISS arguments',function()
    for _,test in ipairs{
      {'proc sql; select Customer_Name length=10 length=12 from FD.Deposits; quit;','PAR-SQL-LENGTH'},
      {'proc sql; select Customer_Name length=1.5 from FD.Deposits; quit;','PAR-SQL-LENGTH'},
      {'proc sql; select Customer_Name length=0 from FD.Deposits; quit;','SEM-SQL-LENGTH'},
      {'proc sql; select Customer_Name length=32768 from FD.Deposits; quit;','SEM-SQL-LENGTH'},
      {'proc sql; select Principal length=4 from FD.Deposits; quit;','SEM-SQL-LENGTH'},
      {'proc sql; select input(Customer_Name, ??) from FD.Deposits; quit;','PAR-SQL-INPUT'},
      {'data Test; x=input("1", ??? best12.); run;','PAR-EXPR'},
      {'data Test; x=put(1, ?? best12.); run;','PAR-EXPR'},
      {'proc sql; select Principal as p format=8. format=9. from FD.Deposits; quit;','PAR-SQL-FORMAT'},
      {'proc sql; select Principal as p format= from FD.Deposits; quit;','PAR-SQL-FORMAT'},
      {'proc sql; select Principal format=comma from FD.Deposits; quit;','PAR-SQL-FORMAT'},
      {'proc sql; select Principal+1 as Amount from FD.Deposits group by calculated Typo; quit;','SEM-UNBOUND'},
      {'proc sql; select sum(Principal) as Amount from FD.Deposits group by calculated Amount; quit;','SEM-SQL-AGG'},
      {"data Test; count=nmiss('bad'); run;",'FUNC-TYPE'},
      {'data Test; count=nmiss(); run;','FUNC-ROWWISE'},
      {'data A B; x=today(); output; run;','SQL-OUTPUT-REPLAY'},
    } do
      local result=compiler.transpile(test[1],{dialect='spark',schema_provider=schema})
      local found=false
      for _,d in ipairs(result.diagnostics) do found=found or d.code==test[2] end
      assert.is_false(result.ok,test[1])
      assert.is_true(found,test[2]..' in '..test[1])
    end
  end)
end)
