/*
MIT License

Copyright (c) 2026 Abhishek Ulayil

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
*/

/* Run in Base SAS to produce the optional comparison file. */
options locale=en_US yearcutoff=1926;
data src;
  input seq x;
  datalines;
1 0.285
2 0.145
3 1.005
4 -0.285
5 3.141592653589793
6 1234567890123
7 1234567890.12
8 .
;
run;
/* BEGIN SHARED */
proc sql;
  create table results as
  select seq, put(x,best12.) as rendered, cat('[',x,']') as joined,
    put(x,percent9.) as pct, put(x,commax18.2) as european,
    put(x,nlmny20.2) as currency, put(1,worddate18.) as words,
    put(1,mmddyy8.) as us, put(1,ddmmyy8.) as eu, put(1,yymmdd6.) as shortdate,
    input('01/02/60',mmddyy8.) as usday, input('02/01/60',ddmmyy8.) as euday,
    input('600102',yymmdd6.) as shortday, input('JAN60',monyy5.) as mon,
    input('31DEC1959:23:59:59.875',datetime22.) as stamp,
    input('12:34:56.125',time12.) as clock, input('($1,234.50)',dollar12.) as cost,
    input('28.5%',percent8.) as rate, input('1.234,50',commax12.) as amount
  from src;
quit;
/* END SHARED */
proc export data=results outfile='format_edges.csv' dbms=csv replace;
run;
