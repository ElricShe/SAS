%macro rename(dsetin=, vars=, varn=,);

     
%let rename=;

%let xn=1;

%do %until ( %scan(&vars,&xn)= );
    %let token1 = %scan(&vars,&xn);
	%let token2 = %scan(&varn,&xn);
	%let rename=&rename &token1 = &token2;
	%let xn=%EVAL(&xn + 1);
%end;

	proc datasets library=work noprint;
	modify &dsetin;
	rename &rename;
	run;quit;


%mend rename;

data prices;
  input stkcd close vol;
  datalines;
1 10.5 100
2 20.1 250
3 7.3 80
;
run;

%rename(dsetin=prices, vars=close vol, varn=px volume);

proc print data=prices; run;
