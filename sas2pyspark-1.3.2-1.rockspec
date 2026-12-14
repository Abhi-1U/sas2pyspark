rockspec_format = "3.0"
package = "sas2pyspark"
version = "1.3.2-1"
-- Local source distribution. Build it from the unpacked root with luarocks make.
source = { url = "file://." }
description = {
  license = "MIT",
  summary = "A Lua and LPeg compiler for a subset of SAS DATA steps and PROC SQL",
}
dependencies = { "lua >= 5.3, < 5.5", "lpeg >= 1.0", "luafilesystem >= 1.7" }
test_dependencies = { "busted >= 2.0" }
build = { type = "builtin" }
test = { type = "busted" }
