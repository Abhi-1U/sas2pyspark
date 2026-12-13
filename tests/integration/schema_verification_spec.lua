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
local csv = require('sas2pyspark.schema_csv')

local input = {
  ['fd.input']={{name='Amount',type='numeric'},{name='Label',type='character',length=12}},
}

local function codes(diagnostics)
  local result = {}
  for _, diagnostic in ipairs(diagnostics) do result[#result + 1] = diagnostic.code end
  return result
end

describe('output schema verification', function()
  it('uses compiler-derived schemas after SELECT, RENAME, and KEEP/DROP', function()
    local expected = csv.parse([[libname,memname,name,type,length,varnum
FD,Stage,Label,character,12,2
FD,Stage,Value,numeric,8,1
FD,Final,Value,numeric,8,1
FD,Final,NewLabel,character,12,2
]], 'expected.csv')
    local result = compiler.transpile([[
      proc sql;
        create table FD.Stage as select Amount as Value format=comma14.2, Label from FD.Input;
        select Amount from FD.Input;
      quit;
      data FD.Final(keep=Value Label rename=(Label=NewLabel)); set FD.Stage; run;
    ]], {dialect='spark', schema_provider=input, expected_schema=expected})
    assert.is_true(result.ok, result.diagnostics[1] and result.diagnostics[1].message)
    local actual = result.semantic.output_schema
    assert.is_true(compiler.verify_schema(actual, expected))
    local column = actual['fd.final'][1]
    assert.same({name='Value',type='numeric',length=8,varnum=1,format='comma14.2'}, column)
  end)

  it('fails compilation for missing and unexpected datasets and column order changes', function()
    local source = 'data FD.Copy; set FD.Input; run;'
    local expected = {
      ['fd.copy']={{name='Label',type='character',length=12},{name='Amount',type='numeric'}},
      ['fd.absent']={{name='X',type='numeric'}},
    }
    local result = compiler.transpile(source, {schema_provider=input,expected_schema=expected})
    assert.is_false(result.ok)
    assert.is_nil(result.sql)
    assert.equals('analyze',result.metadata.last_phase)
    assert.same({'SCHEMA-COLUMN-NAME','SCHEMA-COLUMN-NAME','SCHEMA-MISSING-TABLE'},codes(result.diagnostics))
    expected = {}
    result = compiler.transpile(source, {schema_provider=input,expected_schema=expected})
    assert.same({'SCHEMA-UNEXPECTED-TABLE'},codes(result.diagnostics))
  end)

  it('reports Spark physical types separately from SAS column descriptors', function()
    local schema = csv.parse([[libname,memname,name,type,length,varnum,format,informat
FD,Source,Start,date,8,1,,ANYDTDTE.
FD,Source,Label,character,12,2,$CHAR12.,
]], 'schema.csv')
    local result = compiler.transpile([[
      proc sort data=FD.Source out=FD.Sorted; by Start; run;
      proc sql;
        create table FD.Bounds as
        select intnx('month', min(Start), 0) as Month_Start format=date9.,
               count(*) as N from FD.Sorted;
      quit;
      data FD.Copy(keep=Month_Start Seconds);
        set FD.Bounds;
        format Seconds time8.;
        Seconds=0;
      run;
    ]], {dialect='spark', schema_provider=schema})
    assert.is_true(result.ok, result.diagnostics[1] and result.diagnostics[1].message)
    local tables = result.sql.output_manifest.tables
    assert.equals(3,#tables)
    local date = {kind='date',unit='days',epoch='1960-01-01'}
    assert.same({'FD','Sorted'},tables[1].name_parts)
    assert.same({type='numeric',length=8,informat='ANYDTDTE.',temporal=date},tables[1].columns[1].sas)
    assert.same({name='Label',position=2,spark_type='STRING',
      sas={type='character',length=12,format='$CHAR12.'}},tables[1].columns[2])
    assert.same({name='Month_Start',position=1,spark_type='DOUBLE',
      sas={type='numeric',length=8,format='date9.',temporal=date}},tables[2].columns[1])
    assert.same({kind='time',unit='seconds',epoch='midnight'},tables[3].columns[2].sas.temporal)
    assert.matches('CAST(`__sas_output`.`Month_Start` AS DOUBLE)',result.sql.statements[2].sql,1,true)
    assert.matches('CAST(`__sas_output`.`N` AS DOUBLE)',result.sql.statements[2].sql,1,true)
  end)

  it('checks storage types, byte lengths and missing columns', function()
    local expected = {
      Input={{name='Amount',type='character',length=4}, {name='Label',type='character',length=20},
        {name='Extra',type='numeric'}},
    }
    local ok, diagnostics = compiler.verify_schema({['WORK.INPUT']=input['fd.input']}, expected)
    assert.is_false(ok)
    assert.same({'SCHEMA-COLUMN-COUNT','SCHEMA-COLUMN-TYPE','SCHEMA-COLUMN-LENGTH'},codes(diagnostics))
  end)

  it('rejects descriptor gaps, mixed keys and duplicate normalized dataset aliases', function()
    for _, expected in ipairs{
      {Table={{name='X',type='numeric',varnum=2}}},
      {Table={{name='X',type='numeric'}, extra=true}},
      {Table={{name='X',type='numeric'}},['work.Table']={{name='X',type='numeric'}}},
    } do
      local ok, diagnostics = compiler.verify_schema({}, expected)
      assert.is_false(ok)
      assert.same({'SCHEMA-DESCRIPTOR'},codes(diagnostics))
    end
  end)

  it('retains the original SAS error if analysis cannot produce a complete output schema', function()
    local result = compiler.transpile('data Work.Out; x=unknown(1); run;', {
      expected_schema={['work.out']={{name='x',type='numeric'}}},
    })
    assert.is_false(result.ok)
    assert.same({'FUNC-UNSUPPORTED'},codes(result.diagnostics))
  end)
end)
