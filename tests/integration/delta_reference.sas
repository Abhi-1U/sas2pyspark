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

/* Run with Base SAS in a writable directory. Compare the resulting CSV
   with spark_delta_formats.py --sas-reference delta_reference.csv. */
options datestyle=mdy yearcutoff=1926;
data src;
  input seq x y;
  datalines;
1 2.5 2
2 -2.5 2
3 0.125 0.1
4 -0.125 0.1
5 1234.125 3
6 0.9 0.3
7 -7 3
8 10 0
9 . 3
10 0 10
11 1.005 1
12 20 2
;
run;
/* BEGIN SHARED */
proc format;
  value bands 0 -< 10='low' 10 - 20='high' other='out';
run;
data results;
  set src;
  whole=put(x,comma8.0);
  cents=put(x,comma12.2);
  money=put(x,dollar12.2);
  rate=put(x,percent12.2);
  compact=put(x,best12.);
  band=put(x,bands.);
  joined=catx('-',x,y);
  rem=mod(x,y);
  rawrem=modz(x,y);
  d7=put(0,date7.);
  d11=put(0,date11.);
  mon=put(0,monyy7.);
  ymd=put(0,yymmddn8.);
  stamp=put(45296,datetime20.);
  clock=put(45296,time8.);
  upper=put('abc',$upcase5.);
  parsed=input('19600101',yymmdd8.);
  ambig=input('01/02/1960',anydtdte32.);
run;
/* END SHARED */
data export;
  set results;
  array strings {*} _character_;
  do i=1 to dim(strings);
    strings[i]=left(strings[i]);
  end;
  drop i;
run;
proc export data=export outfile='delta_reference.csv' dbms=csv replace;
run;
