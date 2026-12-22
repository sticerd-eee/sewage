// Batch the two projected vectors per specification. All inputs are local.
// The only values returned from evaluate() are aggregate sums and counts.
#define R_NO_REMAP
#define ACCELERATE_NEW_LAPACK
#define COMPLEX DSP_COMPLEX_TYPE
#include <Accelerate/Accelerate.h>
#undef COMPLEX
#include <Rinternals.h>
#include <algorithm>
#include <cmath>
#include <vector>
#include <numeric>
using namespace std;

extern "C" SEXP neighbours(SEXP lat, SEXP lon) {
    // Match fixest 0.14.1 triangular distance, cutoff 1 km.
    const double limit=3.14159/(180*111);
    vector<int> left,right;
    const int n=Rf_length(lat);
    const double *y=REAL(lat),*x=REAL(lon);
    for(int i=0;i<n;++i) {
        for(int j=i+1;j<n;++j) {
            double dy=y[j]-y[i];
            if(dy>limit) break;
            double dx=x[j]-x[i];
            if(abs(dx)>2.1*limit) continue; // all coordinates in England
            dx*=cos(.5*(y[i]+y[j]));
            if(dx*dx+dy*dy<=limit*limit) {left.push_back(i);right.push_back(j);}
        }
    }
    SEXP result=PROTECT(Rf_allocMatrix(INTSXP,left.size(),2));
    copy(left.begin(),left.end(),INTEGER(result));
    copy(right.begin(),right.end(),INTEGER(result)+left.size());
    UNPROTECT(1);
    return result;
}

// Select the shortest descending prefix reaching the required mass. The pivot
// is the mean of the remaining positive weights. Equal weights are interchangeable.
static int top80(double *a,int len,double target) {
    int used=0;
    while(len>32) {
        const double pivot=accumulate(a,a+len,0.)/len;
        int above=0;
        double mass=0.;
        for(int i=0;i<len;++i) if(a[i]>pivot){
            mass+=a[i];
            swap(a[i],a[above++]);
        }
        if(above==0||above==len)break;
        if(mass>=target) len=above;
        else {a+=above;len-=above;used+=above;target-=mass;}
    }
    sort(a,a+len,greater<double>());
    for(int i=0;i<len;++i)if((target-=a[i])<=0)return used+i+1;
    return used+len;
}
extern "C" SEXP evaluate_grid(SEXP Z,SEXP B,SEXP ids,SEXP edges,SEXP sizes) {
    const int n=Rf_nrows(Z),p=Rf_ncols(Z),total=Rf_ncols(B)/2;
    const int *id=INTEGER(ids), *pairs=INTEGER(edges);
    const int points=INTEGER(sizes)[0],ms=INTEGER(sizes)[1],ls=INTEGER(sizes)[2],
              prop=INTEGER(sizes)[3],ne=Rf_nrows(edges);
    const int q=16;
    if(total%q||Rf_nrows(B)!=p||Rf_nrows(ids)!=n)Rf_error("Invalid dimensions");
    SEXP out=PROTECT(Rf_allocMatrix(REALSXP,total,8));
    double *v=REAL(out);
    vector<double> scores(n*q*2),places(points*q),msoa(ms*q),lsoa(ls*q),w(prop*q);
    for(int start=0;start<total;start+=q) {
        fill(places.begin(),places.end(),0.);
        fill(msoa.begin(),msoa.end(),0.);
        fill(lsoa.begin(),lsoa.end(),0.);
        fill(w.begin(),w.end(),0.);
        // Z is n x p, B holds consecutive blocks of 16 residual exposure
        // projections followed by 16 outcome residual projections.
        cblas_dgemm(CblasColMajor,CblasTrans,CblasTrans,2*q,n,p,1.,
                    REAL(B)+2*start*p,p,REAL(Z),n,0.,scores.data(),2*q);
        double ss[q]={}, mix[q]={}, hc[q]={},clm[q]={},cll[q]={},con[q]={};
        for(int i=0;i<n;i++){
            const double *x=&scores[i*2*q], *e=x+q;
            double *a=&places[id[i]*q], *b=&msoa[id[i+n]*q], *c=&lsoa[id[i+2*n]*q];
            const int property=id[i+3*n];
            const double mixed=id[i+4*n];
            for(int j=0;j<q;j++){
                double score=x[j]*e[j], weight=x[j]*x[j];
                ss[j]+=weight;mix[j]+=mixed*weight;hc[j]+=score*score;
                a[j]+=score;b[j]+=score;c[j]+=score;
                w[property+j*prop]+=weight;
            }
        }
        for(int i=0;i<points*q;i+=q)for(int j=0;j<q;j++)con[j]+=places[i+j]*places[i+j];
        for(int i=0;i<ne;i++){
            const double *a=&places[pairs[i]*q], *b=&places[pairs[i+ne]*q];
            for(int j=0;j<q;j++)con[j]+=2*a[j]*b[j];
        }
        for(int i=0;i<ms*q;i+=q)for(int j=0;j<q;j++)clm[j]+=msoa[i+j]*msoa[i+j];
        for(int i=0;i<ls*q;i+=q)for(int j=0;j<q;j++)cll[j]+=lsoa[i+j]*lsoa[i+j];
        for(int j=0;j<q;j++){
            const int k=start+j;
            double *weights=&w[j*prop];
            double sq=inner_product(weights,weights+prop,weights,0.);
            v[k]=ss[j];v[k+total]=con[j];v[k+2*total]=clm[j];v[k+3*total]=cll[j];
            v[k+4*total]=hc[j];v[k+5*total]=mix[j]/ss[j];
            v[k+6*total]=ss[j]*ss[j]/sq;
            v[k+7*total]=top80(weights,prop,.8*ss[j]);
        }
        R_CheckUserInterrupt();
    }
    UNPROTECT(1);
    return out;
}
