%macro sq(dsetin=, dsetout=, vars=, code=, year=, month=,);

%if &dsetout = %then %let dsetout = &dsetin;
     
%let mer=;
%let varm=;
%let xn=1;
  
%do %until ( %scan(&vars,&xn)= );
    %let token = %scan(&vars,&xn);
	%let mer=&mer , a.&token -b.&token as sq_&token;
	%let varm=&varm sq_&token;
	%let xn=%EVAL(&xn + 1);
%end;

%let xn=%eval(&xn-1);

	proc delete data=temp; run;
	
	proc sql;
	create table temp as select a.* &mer from &dsetin as a 
	left join &dsetin as b on a.&year =b.&year and a.&month-3=b.&month  and a.&code =b.&code; quit;

	data &dsetout;
    set temp;
  		array trimvars{&xn} &vars;
		array trimvarm{&xn} &varm;
  			do xi = 1 to dim(trimvars);
				if &month=3 then trimvarm{xi}=trimvars{xi};
			end;
	drop xi;
	run;  

%mend sq;

data temp;
  x=1;
run;

data qtr;
  input stkcd year month earnings;
  datalines;
1 2020 3 10
1 2020 6 25
1 2020 9 41
1 2020 12 60
2 2020 3 5
2 2020 6 12
2 2020 9 20
2 2020 12 33
;
run;

%sq(dsetin=qtr, dsetout=qtr_sq, vars=earnings, code=stkcd, year=year, month=month);

proc print data=qtr_sq; run;
