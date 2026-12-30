%macro ttm(dsetin=, dsetout=, vars=, code=, year=, month=,);

%if &dsetout = %then %let dsetout = &dsetin;
     
%let mer=;
%let varm=;
%let xn=1;
  
%do %until ( %scan(&vars,&xn)= );
    %let token = %scan(&vars,&xn);
	%let mer=&mer , a.&token +b.&token -c.&token as ttm_&token;
	%let varm=&varm ttm_&token;
	%let xn=%EVAL(&xn + 1);
%end;

%let xn=%eval(&xn-1);

	proc delete data=temp; run;
	
	proc sql;
	create table temp as select a.* &mer from &dsetin as a 
	left join &dsetin as b on a.&year - 1=b.&year and b.&month =12 and a.&code =b.&code
	left join &dsetin as c on a.&year - 1=c.&year and a.&month =c.&month and a.&code =c.&code ; quit;

	data &dsetout;
    set temp;
  		array trimvars{&xn} &vars;
		array trimvarm{&xn} &varm;
  			do xi = 1 to dim(trimvars);
				if &month=12 then trimvarm{xi}=trimvars{xi};
			end;
	drop xi;
	run;  

%mend ttm;

data temp;
  x=1;
run;

data fin;
  input stkcd year month revenue profit;
  datalines;
1 2019 12 400 40
1 2020 3 110 12
1 2020 6 230 25
1 2020 9 340 36
1 2020 12 460 50
2 2019 12 300 20
2 2020 3 80 6
2 2020 6 170 14
2 2020 9 260 22
2 2020 12 350 30
;
run;

%ttm(dsetin=fin, dsetout=fin_ttm, vars=revenue profit, code=stkcd, year=year, month=month);

proc print data=fin_ttm; run;
