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

--- Package the runtime from this compiler checkout, never the driver's site-packages.
local M={}
local location=assert(package.searchpath('sas2pyspark.transpilers.standalone',package.path))
local root=(location:match('^(.*[/\\])') or './')..'../../../'

-- An explicit inventory also works with the Lua API and stdout without lfs.
local modules={
  '__init__', '_columns', '_scalar', 'calendar', 'characters', 'checksums',
  'dataframe', 'dynamic_formats', 'export', 'financial', 'format_registry',
  'formats', 'functions', 'hive', 'intervals', 'mutations', 'native_calendar',
  'native_numeric', 'native_text', 'numeric', 'prx', 'randoms', 'session',
}

-- Relative imports, including imports made inside a UDF, must work in a fresh
-- Python worker. Keep the archive alive through lazy actions and reuse it in a
-- long-lived driver. Different revisions have different import and file names.
local loader=[=[
# %% Embedded SAS runtime
def _load_sas_runtime(name, sources):
    import atexit
    import importlib
    from pathlib import Path
    import sys
    from tempfile import TemporaryDirectory
    from weakref import WeakSet
    from zipfile import ZipFile, ZipInfo

    if name in sys.modules:
        return sys.modules[name]._distribute

    directory = TemporaryDirectory(prefix="sas2pyspark-")
    atexit.register(directory.cleanup)
    path = str(Path(directory.name) / (name + ".zip"))
    with ZipFile(path, "w") as archive:
        for filename, source in sources.items():
            archive.writestr(ZipInfo(name + "/" + filename), source)

    sys.path.insert(0, path)
    try:
        runtime = importlib.import_module(name)
    finally:
        sys.path.remove(path)

    contexts = WeakSet()

    def distribute(spark):
        context = spark.sparkContext
        if context not in contexts:
            context.addPyFile(path)
            contexts.add(context)

    runtime._distribute = distribute
    return distribute


]=]

function M.build(ir)
  local warnings,seen={},{}
  for _,graph in ipairs(ir.subgraphs) do
    for code,messages in pairs(graph.warnings or {}) do
      if code=='SEM-STANDALONE-MPMATH' or code=='SEM-STANDALONE-OPENPYXL' then
        for _,message in ipairs(messages) do
          if not seen[message] then
            warnings[#warnings+1]=message
            seen[message]=true
          end
        end
      end
    end
  end
  table.sort(warnings)
  local files={}
  for _,module in ipairs(modules) do
    local name=module..'.py'
    local file,issue=io.open(root..'sas_runtime/'..name,'rb')
    if not file then
      return nil,'Standalone jobs require the full compiler checkout with sas_runtime. '..issue
    end
    local source,read_issue=file:read('*a')
    file:close()
    if not source then return nil,'Cannot read '..name..': '..read_issue end
    if module=='numeric' then
      local count
      source,count=source:gsub('\nfrom %._mpmath import [%w_, ]+\r?\n','\n')
      if count~=1 then return nil,'Cannot isolate the optional mpmath kernels in numeric.py' end
    end
    -- Keep runtime sources readable and preserve Python backslash escapes.
    local literal
    if source:find("'''",1,true) or not source:match('\n$') then
      literal=require('sas2pyspark.transpilers.python').literal(source,true)
    else
      literal="r'''"..source.."'''"
    end
    files[#files+1]='    "'..name..'": '..literal..',\n'
  end
  local sources=table.concat(files)
  local hash=0xcbf29ce484222325
  for i=1,#sources do hash=(hash ~ sources:byte(i)) * 0x100000001b3 end
  local name=('_sasrt_%016x'):format(hash)
  local preamble=loader..'_distribute_sas_runtime = _load_sas_runtime("'..name..'", {\n'..sources..'})\n\n'
  return {name=name,preamble=preamble..'# %% Generated PySpark job\n',warnings=warnings}
end

return M
