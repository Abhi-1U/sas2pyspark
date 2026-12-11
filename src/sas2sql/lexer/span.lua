--- Indexed, half-open byte spans shared by lexer and parser diagnostics.
local function make_span_index(src)
  local starts = {1}
  local i = 1
  while i <= #src do
    local c = src:byte(i)
    if c == 13 then
      i = i + ((src:byte(i+1) == 10) and 2 or 1)
      starts[#starts+1] = i
    elseif c == 10 then
      i = i + 1
      starts[#starts+1] = i
    else i = i + 1 end
  end
  local function loc(offset)
    local lo, hi = 1, #starts
    while lo <= hi do
      local mid = math.floor((lo + hi)/2)
      if starts[mid] <= offset then lo = mid+1 else hi = mid-1 end
    end
    return hi, offset - starts[hi] + 1
  end
  return function(a,b)
    local sl, sc = loc(a)
    local el, ec = loc(b)
    return { start_offset=a, end_offset=b, start_line=sl, start_col=sc,
             end_line=el, end_col=ec }
  end
end
local previous, index
local function for_source(source)
  if previous ~= source then
    previous, index = source, make_span_index(source)
  end
  return index
end
return {
  index=for_source,
  at=function(source, first, after)
    local limit = #source + 1
    first = math.max(1, math.min(first, limit))
    return for_source(source)(first, math.max(first, math.min(after, limit)))
  end,
}
