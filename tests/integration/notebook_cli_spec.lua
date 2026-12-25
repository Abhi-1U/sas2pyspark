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

-- Execute the real CLI with isolated streams and arguments, without having
-- to escape filenames or diagnostic text for a second shell.
local function cli(...)
  local script='cli/sas2pyspark'
  local stdout,stderr=io.tmpfile(),io.tmpfile()
  local env=setmetatable({
    arg={[0]=script,...},
    package={config=package.config,path=package.path},
    io={open=io.open,stdout=stdout,stderr=stderr},
    os=setmetatable({exit=function(code) error(code,0) end},{__index=os}),
  },{__index=_G})
  local ok,status=pcall(assert(loadfile(script,'t',env)))
  assert.is_false(ok)
  local function read(file)
    file:seek('set')
    local value=file:read('a')
    file:close()
    return value
  end
  return status,read(stdout),read(stderr)
end

describe('Interactive notebook CLI',function()
  it('enables revision generation only for non-standalone PySpark Delta jobs',function()
    for _,extra in ipairs{{'--standalone'},{'--output-format','sql'},{'--spark-profile','minio-hive'},
      {'--spark-fidelity','strict'},{'--spark-code-style','raw'}} do
      local status,out,err=cli('-i','demo.sas','-o','-','-t','pyspark','--table-revision-generator',
        table.unpack(extra))
      assert.equals(2,status)
      assert.equals('',out)
      assert.matches('--table-revision-generator requires',err,1,true)
    end
    local input=os.tmpname()
    local source=assert(io.open(input,'wb'))
    source:write('data metrics.events; value=1; run;')
    source:close()
    local path=input..'-Sales Summary.SAS'
    assert(os.rename(input,path))
    local status,out,err=cli('-i',path,'-o','-','-t','pyspark','--table-revision-generator')
    os.remove(path)
    assert.equals(0,status,err)
    assert.matches('pipeline="[a-z_][a-z0-9_]*_sales_summary"',out)
    assert.matches('io.stage(df_metrics_events, "metrics.events")',out,1,true)
    assert.matches('parser.add_argument("--reporting-period", required=True',out,1,true)
    assert.is_nil(out:find('--outputs',1,true))
  end)

  it('requires the PySpark target and respects Python-only option validation',function()
    for _,target in ipairs{'spark','postgres'} do
      local status,out,err=cli('-i','demo.sas','-o','-','-t',target,'--output-format','ipynb')
      assert.equals(2,status)
      assert.equals('',out)
      assert.matches('--output-format ipynb requires --target pyspark',err,1,true)
    end
    local status,_,err=cli('-i','demo.sas','-o','-','-t','pyspark','--output-format=ipynb',
      '--spark-persist-reused')
    assert.equals(2,status)
    assert.matches('--spark-persist-reused requires --spark-lazy-work',err,1,true)
  end)

  it('keeps Python as the default and accepts notebook JSON on stdout',function()
    local function orders(...)
      return cli('-i','examples/getting_started/orders.sas','-s','examples/getting_started/inputs.csv',
        '-t','pyspark','--spark-profile','generic','-o','-',...)
    end
    local status,py,log=orders()
    assert.equals(0,status,log)
    assert.matches('def run(spark):',py,1,true)
    local ok,out,err=orders('--output-format=ipynb','--spark-code-style','raw')
    assert.equals(0,ok,err)
    assert.matches('^%s*{',out)
    assert.matches('"nbformat"%s*:%s*4',out)
    assert.is_nil(out:find('argparse.ArgumentParser(',1,true))
    assert.is_nil(out:find('def run(spark):',1,true))
  end)

  it('keeps a logical sort advisory even when it is the only step',function()
    local input=os.tmpname()
    local file=assert(io.open(input,'wb'))
    file:write('proc sort data=orders; by id; run;')
    file:close()
    local status,out,err=cli('-i',input,'-s','examples/getting_started/inputs.csv',
      '-t','pyspark','-o','-','--standalone','--spark-lazy-work','--output-format','ipynb')
    os.remove(input)
    assert.equals(0,status,err)
    assert.matches('SEM-SORT-LOGICAL',out,1,true)
    assert.matches('PROC SORT',out,1,true)
  end)

  it('keeps interactive source headings when existing step functions are requested',function()
    local input=os.tmpname()
    local file=assert(io.open(input,'wb'))
    file:write('data a; x=1; run;\ndata b; set a; y=x+2; run;\n'..
      'data c; set b; z=y+1; run;\ndata d; set c; t=z-1; run;')
    file:close()
    local status,out,err=cli('-i',input,'-t','pyspark','-o','-','--spark-lazy-work',
      '--standalone','--spark-step-functions','--output-format','ipynb')
    os.remove(input)
    assert.equals(0,status,err)
    assert.matches('def build_b(',out,1,true)
    for step=1,4 do assert.matches('### DATA step · SAS line '..step,out,1,true) end
  end)

  it('preserves an existing output on preflight failure, then includes accepted diagnostics',function()
    local input,output=os.tmpname(),os.tmpname()
    local function write(path,body)
      local file=assert(io.open(path,'wb'))
      file:write(body)
      file:close()
    end
    local function read(path)
      local file=assert(io.open(path,'rb'))
      local value=file:read('a')
      file:close()
      return value
    end
    write(input,[[libname final '/ignore';
data want; x=1; run;
proc export data=want outfile="skip.xlsx" dbms=xlsx replace; run;]])
    write(output,'previous notebook')
    local function compile(...)
      return cli('-i',input,'-o',output,'-t','pyspark','--output-format','ipynb',
        '--standalone','--fail-on-incomplete','--spark-schema','analytics','--spark-lazy-work',
        '--spark-persist-reused','--spark-temporal-mode','native','--spark-window-strategy','auto',...)
    end
    local denied,_,errors=compile()
    local previous=read(output)
    local status,stdout,stderr=compile('--allow-incomplete','mpmath,openpyxl')
    local notebook=read(output)
    os.remove(input)
    os.remove(output)
    assert.equals(1,denied,errors)
    assert.matches('PY-INCOMPLETE',errors,1,true)
    assert.equals('previous notebook',previous)
    assert.equals(0,status,stderr)
    assert.equals('',stdout)
    assert.matches('"nbformat"%s*:%s*4',notebook)
    for _,code in ipairs{'SAS-LIBNAME-MAPPED','SEM-STANDALONE-OPENPYXL'} do
      assert.matches(code,stderr,1,true)
      assert.matches(code,notebook,1,true)
    end
    for _,flag in ipairs{'--allow-incomplete','--spark-persist-reused','--spark-window-strategy'} do
      assert.matches(flag,notebook,1,true)
    end
    assert.is_nil(notebook:find('from sas_runtime',1,true))
  end)
end)
