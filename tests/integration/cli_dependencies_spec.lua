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

-- Busted uses lfs itself. Isolate the CLI's require and output streams.
local function run_without_lfs(cli, output, ...)
  local stdout, stderr = io.tmpfile(), io.tmpfile()
  local attempted = false
  local env = setmetatable({
    arg = {[0]=cli, '-i', 'examples/getting_started/orders.sas',
      '-s', 'examples/getting_started/inputs.csv', '-t', 'pyspark',
      '--spark-profile', 'generic', '-o', output, ...},
    package = {config=package.config, path=package.path},
    io = {open=io.open, stdout=stdout, stderr=stderr},
    os = {exit=function(code) error(code, 0) end},
    require = function(name)
      if name=='lfs' then
        attempted=true
        error("module 'lfs' not found")
      end
      return require(name)
    end,
  }, {__index=_G})
  local ok, status = pcall(assert(loadfile(cli, 't', env)))
  assert.is_false(ok)
  local function contents(file)
    file:seek('set')
    local text=file:read('*a')
    file:close()
    return text
  end
  return status, contents(stdout), contents(stderr), attempted
end

describe('Standalone CLI', function()
  it('inlines selected helpers on stdout without LuaFileSystem', function()
    local status,out,err,attempted=run_without_lfs('cli/sas2pyspark','-','--standalone','--spark-fidelity','idiomatic')
    assert.equals(0,status,err)
    assert.is_false(attempted)
    assert.is_truthy(out:find('def coalesce(',1,true))
    assert.is_truthy(out:find('def number(',1,true))
    assert.is_nil(out:find('def fact(',1,true))
    assert.is_nil(out:find('sas_runtime',1,true))
  end)

  it('rejects standalone for SQL and manifest output', function()
    for _,format in ipairs{'sql','manifest'} do
      local status,out,err=run_without_lfs('cli/sas2pyspark','-','--standalone','--output-format',format)
      assert.equals(2,status)
      assert.equals('',out)
      assert.matches('--standalone requires PySpark Python output',err,1,true)
    end
  end)
end)

for _,cli in ipairs({'cli/sas2pyspark', 'cli/sas2sql'}) do
  describe(cli..' without LuaFileSystem', function()
    it('compiles to standard output without loading lfs', function()
      local status, out, err, attempted=run_without_lfs(cli, '-')
      assert.equals(0, status, err)
      assert.is_false(attempted)
      assert.matches('def run(spark):', out, 1, true)
    end)

    it('explains the optional dependency for direct file output', function()
      local status, out, err=run_without_lfs(cli, 'job.py')
      assert.equals(1, status)
      assert.equals('', out)
      assert.matches('luarocks install luafilesystem', err, 1, true)
      assert.matches('--output -', err, 1, true)
    end)
  end)
end
