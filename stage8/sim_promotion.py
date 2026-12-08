"""8단계 승격 규칙 검정 방법 비교 시뮬레이션 (계획서 5장 "8단계 설계 결정"의 근거). numpy·scipy만 쓴다 (windfc 이미지에 있음).

python -I stage8/sim_promotion.py

7일 × 3시간 구간 8개의 오차 차이(양수 = challenger가 나음)를 만들고, 검정마다 α = 0.05에서 승격 비율을 센다.
  mu = 0 이면 실력이 같다 → 승격 비율이 오탐 비율이다 (0.05 근처여야 안정적)
가정: 구간이 이어지는 AR(1)(phi, 날 경계도 이어짐), 날마다 공통 성분(day_sd), t 분포 꼬리(df). 실제 데이터가 아니다
검정
  day_t       일별 NMAE 차이 7개 t검정 (단측)
  day_perm    일별 차이 7개 부호 뒤집기 순열 검정 (2^7 = 128가지, windfc.trial과 같은 방법)
  int_wilcox  구간 56개 Wilcoxon 부호순위 (구간을 독립으로 봄)
  int_t_naive 구간 56개 t검정 (구간을 독립으로 봄)
  dm_hln      Diebold-Mariano, 구간 56개, Bartlett HAC(지연 8), Harvey-Leybourne-Newbold 보정
  wins4       0.7.0 규칙: 7일 중 4승 이상
"""
import numpy as np, itertools
from scipy import stats
rng=np.random.default_rng(0)
D,B=7,8; N=D*B; A=0.05
signs=np.array(list(itertools.product([1,-1],repeat=D)))
def gen(mu,phi,df,day_sd):
    # 3h 구간 오차 차이: AR(1) + 날별 공통 성분, 두꺼운 꼬리(t)
    e=stats.t.rvs(df,size=N,random_state=rng); x=np.empty(N); x[0]=e[0]
    for i in range(1,N): x[i]=phi*x[i-1]+np.sqrt(1-phi**2)*e[i]
    x+=np.repeat(rng.normal(0,day_sd,D),B)
    return mu+x  # 양수 = challenger가 나음
def dm(x,h=B):
    n=len(x); d=x-x.mean(); g=[d@d/n]+[d[k:]@d[:-k]/n for k in range(1,h)]
    v=(g[0]+2*sum((1-k/h)*g[k] for k in range(1,h)))/n
    if v<=0: v=g[0]/n
    s=x.mean()/np.sqrt(v); s*=np.sqrt((n+1-2*h+h*(h-1)/n)/n)  # HLN
    return stats.t.sf(s,n-1)
def tests(x):
    dd=x.reshape(D,B).mean(1)
    return dict(
      day_t=stats.ttest_1samp(dd,0,alternative='greater').pvalue,
      day_perm=(signs@dd>=dd.sum()-1e-12).mean(),
      int_wilcox=stats.wilcoxon(x,alternative='greater').pvalue,
      int_t_naive=stats.ttest_1samp(x,0,alternative='greater').pvalue,
      dm_hln=dm(x),
      wins4=float((dd>0).sum()<4))  # 기존 규칙: 4승 이상이면 '유의'(p=0)
R=4000
for phi,df,day_sd in [(0.6,30,0.3),(0.8,4,0.5)]:
    print(f"\nphi={phi} t{df} day_sd={day_sd}")
    for mu in [0,0.3,0.6,1.0]:
        rej={}
        for _ in range(R):
            for k,p in tests(gen(mu,phi,df,day_sd)).items(): rej[k]=rej.get(k,0)+(p<A)
        print(f" mu={mu}: "+"  ".join(f"{k} {v/R:.3f}" for k,v in rej.items()))
