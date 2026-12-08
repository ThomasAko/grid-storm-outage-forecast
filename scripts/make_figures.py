"""README figures from the run's SQL views (exported as CSV).

Usage: python scripts/make_figures.py reports/v2_views docs/images
Every number is read from the CSVs; nothing is typed by hand.
"""
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt, numpy as np, pandas as pd
from matplotlib.patches import FancyBboxPatch
from decimal import Decimal, ROUND_HALF_UP
def r1(x): return Decimal(str(x)).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)
import sys, os
E=sys.argv[1] if len(sys.argv)>1 else "reports/v2_views"
OUT=sys.argv[2] if len(sys.argv)>2 else "docs/images"
os.makedirs(OUT,exist_ok=True)
BLUE,ORANGE,AQUA,GRAY,TXT,TXT2,GRID="#257de0","#f47230","#00b894","#b5b5b5","#191919","#666666","#e6e6e6"
plt.rcParams.update({"font.size":10,"axes.edgecolor":GRID,"axes.labelcolor":TXT2,"xtick.color":TXT2,"ytick.color":TXT2,
 "axes.spines.top":False,"axes.spines.right":False})
def title(ax,t): ax.set_title(t,loc="left",color=TXT,fontsize=11.5)

# gust vs severity
d=pd.read_csv(f"{E}/v_04_forecast_gust_vs_severity.csv")
lab=[s.split(") ")[1] for s in d.forecast_gust_band]
fig,axs=plt.subplots(1,2,figsize=(9,3.6),dpi=150)
for ax,col,t in [(axs[0],"pct_minor_or_worse","Minor or worse (≥ 1k customers out)"),(axs[1],"pct_major_or_worse","Major or worse (≥ 25k)")]:
    ax.bar(lab,d[col],0.7,color=BLUE,zorder=3)
    for i,v in enumerate(d[col]): ax.text(i,v*1.02,f"{v:.1f}%" if v>=1 else f"{v:.2f}%",ha="center",va="bottom",fontsize=8,color=TXT)
    ax.set_ylabel("% of county-days"); ax.grid(axis="y",color=GRID,zorder=0); title(ax,t)
    ax.set_xlabel("Forecast peak gust (m/s)"); ax.tick_params(axis="x",labelsize=8)
fig.tight_layout(); fig.savefig(f"{OUT}/gust_vs_severity.png"); plt.close(fig)

# lift by decile
d=pd.read_csv(f"{E}/v_07_lift_by_decile.csv")
fig,ax=plt.subplots(figsize=(8,3.4),dpi=150); x=np.arange(10); w=0.38
ax.bar(x-w/2,d.pct_of_customer_hours,w-0.04,color=BLUE,label="Share of customer-hours",zorder=3)
ax.bar(x+w/2,d.pct_of_major_days,w-0.04,color=AQUA,label="Share of major-or-worse county-days",zorder=3)
ax.text(-w/2,d.pct_of_customer_hours[0]+1.5,f"{d.pct_of_customer_hours[0]:.0f}%",ha="center",fontsize=8.5,color=TXT)
ax.text(w/2,d.pct_of_major_days[0]+1.5,f"{d.pct_of_major_days[0]:.0f}%",ha="center",fontsize=8.5,color=TXT)
ax.set_xticks(x,[f"{i}" for i in range(1,11)]); ax.set_xlabel("Decile of county-days ranked by forecast risk (1 = riskiest 10%)")
ax.set_ylabel("% of 2024 total"); ax.set_ylim(0,100); ax.grid(axis="y",color=GRID,zorder=0); ax.legend(frameon=False,fontsize=9)
title(ax,"Where the 2024 outages fell, by forecast risk decile")
fig.tight_layout(); fig.savefig(f"{OUT}/lift_by_decile.png"); plt.close(fig)

# confusion (row-normalised)
d=pd.read_csv(f"{E}/v_06_severity_confusion.csv").set_index("actual")
m=d.values.astype(float); rn=m/m.sum(1,keepdims=True)*100
names=["None","Minor","Moderate","Major","Severe"]
fig,ax=plt.subplots(figsize=(6.2,4.6),dpi=150)
im=ax.imshow(rn,cmap="Blues",vmin=0,vmax=100)
for i in range(5):
    for j in range(5):
        ax.text(j,i,f"{rn[i,j]:.0f}%\n({int(m[i,j]):,})",ha="center",va="center",fontsize=7.5,color="white" if rn[i,j]>55 else TXT)
ax.set_xticks(range(5),names); ax.set_yticks(range(5),names); ax.set_xlabel("Forecast level"); ax.set_ylabel("Actual level")
for s in ax.spines.values(): s.set_visible(False)
title(ax,"Forecast vs actual level, 2024 (row %)")
fig.tight_layout(); fig.savefig(f"{OUT}/severity_confusion.png"); plt.close(fig)

# storm size
d=pd.read_csv(f"{E}/v_10_named_storms.csv").set_index("event").loc[["Ida","Ian","Beryl","Helene","Milton"]]
fig,ax=plt.subplots(figsize=(8,3.8),dpi=150); y=np.arange(5)[::-1]; h=0.36
ax.barh(y+h/2,d.actual_customer_hours/1e6,h-0.04,color=GRAY,label="Actual",zorder=3)
ax.barh(y-h/2,d.predicted_customer_hours/1e6,h-0.04,color=BLUE,label="Forecast the day before",zorder=3)
for yi,a,p in zip(y,d.actual_customer_hours/1e6,d.predicted_customer_hours/1e6):
    ax.text(a+1.5,yi+h/2,f"{a:.0f} M",va="center",fontsize=8,color=TXT)
    ax.text(p+1.5,yi-h/2,f"{p:.0f} M ({p/a*100:.0f}%)",va="center",fontsize=8,color=TXT)
ax.set_yticks(y,d.index); ax.set_xlim(0,175); ax.set_xlabel("Customer-hours of interruption (millions)")
ax.grid(axis="x",color=GRID,zorder=0); ax.legend(frameon=False,fontsize=9,loc="upper center",bbox_to_anchor=(0.5,-0.2),ncol=2)
title(ax,"How big each storm was, and how big the model said it would be")
fig.tight_layout(); fig.savefig(f"{OUT}/storm_size.png"); plt.close(fig)

# sensitivity: advantage per scenario
d=pd.read_csv(f"{E}/v_09_sensitivity.csv").sort_values("model_advantage_musd").reset_index(drop=True)
fig,ax=plt.subplots(figsize=(8,3.4),dpi=150)
ax.bar(np.arange(72),d.model_advantage_musd,0.8,color=BLUE,zorder=3)
ax.axhline(0,color=TXT2,lw=1)
ax.text(0,d.model_advantage_musd[0]+130,f"smallest: +${d.model_advantage_musd[0]:.0f}M",fontsize=8.5,color=TXT)
ax.text(71,d.model_advantage_musd.iloc[-1]+40,f"largest: +${d.model_advantage_musd.iloc[-1]:,.0f}M",fontsize=8.5,color=TXT,ha="right")
ax.set_xticks([]); ax.set_xlabel("72 cost scenarios, sorted")
ax.set_ylabel("Model minus gust rule ($M)"); ax.grid(axis="y",color=GRID,zorder=0)
title(ax,"How much more the model's allocation is worth than the gust rule's, 2024")
fig.tight_layout(); fig.savefig(f"{OUT}/sensitivity.png"); plt.close(fig)

# state-month burden top 15
d=pd.read_csv(f"{E}/v_03_state_month_burden.csv").head(15)
mon=["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"]
lab=[f"{s} {mon[m-1]}" for s,m in zip(d.state_abbr,d.month)]
fig,ax=plt.subplots(figsize=(7,4.4),dpi=150); y=np.arange(15)[::-1]
ax.barh(y,d.cust_hours_per_customer_per_year,0.65,color=BLUE,zorder=3)
for yi,v in zip(y,d.cust_hours_per_customer_per_year): ax.text(v+0.15,yi,f"{v:.1f} h",va="center",fontsize=8,color=TXT)
ax.set_yticks(y,lab); ax.set_xlabel("Hours without power per customer, average year 2020-2024")
ax.grid(axis="x",color=GRID,zorder=0); title(ax,"The 15 worst state-months")
fig.tight_layout(); fig.savefig(f"{OUT}/state_month_burden.png"); plt.close(fig)

# 1 PR-AUC (v2 test 2024)
levels=["Minor+\n(≥1k out)","Moderate+\n(≥5k)","Major+\n(≥25k)","Severe\n(≥100k)"]
v5=pd.read_csv(f"{E}/v_05_model_vs_baselines.csv").set_index("model")
cols=["pr_auc_minor_plus","pr_auc_moderate_plus","pr_auc_major_plus","pr_auc_severe"]
data={"Model (HRRR forecast + history)":(list(v5.loc["gbt",cols]),BLUE),
      "County history":(list(v5.loc["climatology",cols]),AQUA),
      "Forecast peak gust":(list(v5.loc["wind_rule",cols]),ORANGE)}
conf=pd.read_csv(f"{E}/v_06_severity_confusion.csv").set_index("actual").values
n=conf.sum(); base=[conf[k:].sum()/n for k in range(1,5)]
fig,ax=plt.subplots(figsize=(8,4.4),dpi=150)
x=np.arange(4); w=0.24
for i,(name,(v,c)) in enumerate(data.items()):
    b=ax.bar(x+(i-1)*w,v,w-0.03,color=c,label=name,zorder=3)
    if i==0:
        for xi,vi in zip(x,v): ax.text(xi-w,vi*1.12,f"{vi:.3f}",ha="center",va="bottom",fontsize=8.5,color=TXT)
for xi,bv in zip(x,base):
    ax.hlines(bv,xi-1.6*w,xi+1.6*w,colors=TXT2,linestyles=(0,(3,2)),lw=1.2,zorder=4)
ax.plot([],[],color=TXT2,ls=(0,(3,2)),lw=1.2,label="Random ranking (base rate)")
ax.set_yscale("log"); ax.set_ylim(5e-5,4)
ax.set_xticks(x,levels); ax.set_ylabel("PR-AUC (log scale)")
ax.grid(axis="y",color=GRID,zorder=0); ax.legend(frameon=False,fontsize=9,loc="upper right",ncol=2)
ax.set_title("Severity forecast on the 2024 test year",loc="left",color=TXT,fontsize=12)
fig.tight_layout(); fig.savefig(f"{OUT}/pr_auc_v2.png"); plt.close(fig)

# 2 net value by policy
v8=pd.read_csv(f"{E}/v_08_crew_allocation_value.csv"); v8=v8[v8.split=="test"].set_index("policy")
thr=v8.loc["wind_rule","wind_threshold_ms"]
pol=["Perfect foresight","Model","No pre-staging",f"Gust rule (≥{thr:.0f} m/s)","County history"]
val=list(v8.loc[["perfect","model","none","wind_rule","climatology"],"net_value_musd"])
col=[GRAY,BLUE,GRAY,ORANGE,AQUA]
fig,ax=plt.subplots(figsize=(8,3.6),dpi=150)
y=np.arange(len(pol))[::-1]
ax.barh(y,val,0.6,color=col,zorder=3)
for yi,v in zip(y,val):
    s=f"${v:,.1f}M" if v>=0 else f"−${-v:,.1f}M"
    ax.text(v+(12 if v>=0 else -12),yi,s,va="center",ha="left" if v>=0 else "right",fontsize=8.5,color=TXT)
ax.axvline(0,color=TXT2,lw=1,zorder=4)
ax.set_yticks(y,pol); ax.set_xlim(-680,720)
ax.set_xlabel("Net value of pre-staged crews, 2024 ($M, illustrative costs)")
ax.grid(axis="x",color=GRID,zorder=0)
ax.set_title("Crew allocation under a fixed budget",loc="left",color=TXT,fontsize=12)
fig.tight_layout(); fig.savefig(f"{OUT}/allocation_value_v2.png"); plt.close(fig)

# 3 storms
v10=pd.read_csv(f"{E}/v_10_named_storms.csv").set_index("event").loc[["Ida","Ian","Beryl","Helene","Milton"]]
storms=["Ida (2021)","Ian (2022)","Beryl (2024)","Helene (2024)","Milton (2024)"]
model=list(v10.model_net_musd); gust=list(v10.wind_rule_net_musd); perf=list(v10.perfect_net_musd)
fig,ax=plt.subplots(figsize=(8,4),dpi=150)
y=np.arange(5)[::-1]; h=0.26
for off,v,c,n in [(h,perf,GRAY,"Perfect foresight"),(0,model,BLUE,"Model"),(-h,gust,ORANGE,"Gust rule")]:
    ax.barh(y+off,v,h-0.04,color=c,label=n,zorder=3)
    for yi,vi in zip(y,v): ax.text(vi+0.2,yi+off,f"${r1(vi)}M",va="center",fontsize=8,color=TXT)
ax.set_yticks(y,storms); ax.set_xlim(0,23)
ax.set_xlabel("Net value of pre-staged crews during the storm ($M, illustrative costs)")
ax.grid(axis="x",color=GRID,zorder=0)
ax.legend(frameon=False,fontsize=9,loc="lower right")
ax.set_title("Hurricane replays, all out of sample",loc="left",color=TXT,fontsize=12)
fig.tight_layout(); fig.savefig(f"{OUT}/storm_replays_v2.png"); plt.close(fig)

# 4 pipeline diagram
fig,ax=plt.subplots(figsize=(7.6,2.9),dpi=200); ax.set_xlim(0,10); ax.set_ylim(-0.4,3.3); ax.axis("off")
def box(x,y,w,h,t,fc,ec):
    ax.add_patch(FancyBboxPatch((x,y),w,h,boxstyle="round,pad=0.02,rounding_size=0.08",fc=fc,ec=ec,lw=1.2))
    ax.text(x+w/2,y+h/2,t,ha="center",va="center",fontsize=7.5,color=TXT)
def arrow(x1,y1,x2,y2): ax.annotate("",(x2,y2),(x1,y1),arrowprops=dict(arrowstyle="-|>",color=TXT2,lw=1.2))
L="#eaf2fc"
box(0.1,2.3,2.0,0.75,"EAGLE-I outages\n15-min, every US county",L,BLUE)
box(0.1,1.3,2.0,0.75,"NOAA HRRR forecasts\nGRIB2 on AWS, day-ahead",L,BLUE)
box(0.1,0.3,2.0,0.75,"GHCN weather,\nCensus counties",L,BLUE)
box(2.8,1.15,1.9,1.05,"Clean + features\nPySpark, Delta\nbronze → silver",  "#f5f5f5",GRAY)
box(5.3,1.15,1.9,1.05,"Forecast\nseverity (4 levels)\n+ customer-hours\nSpark ML, MLflow","#f5f5f5",GRAY)
box(7.8,1.15,2.1,1.05,"Allocate crews\nfixed budget per region\nvalue in $ vs\ntoday's gust rule","#f5f5f5",GRAY)
for yy in (2.67,1.67,0.67): arrow(2.12,yy,2.78,1.67)
arrow(4.72,1.67,5.28,1.67); arrow(7.22,1.67,7.78,1.67)
ax.text(5,-0.25,"Databricks (Unity Catalog, Asset Bundle, SQL views)  ·  or AWS (Glue, Athena, Step Functions) via Terraform",ha="center",fontsize=7.5,color=TXT2)
fig.tight_layout(); fig.savefig(f"{OUT}/pipeline.png"); plt.close(fig)

# data cleaning: rows kept and removed per year, and blank counts by month
d=pd.read_csv(f"{E}/v_01_data_quality.csv")
kept=d.rows_raw-d.removed_unparseable_or_negative-d.removed_impossible_counts-d.removed_unknown_county
fig,axs=plt.subplots(1,2,figsize=(10,3.8),dpi=150,gridspec_kw={"width_ratios":[1,1.5]})
ax=axs[0]; x=np.arange(len(d)); bot=np.zeros(len(d))
for vals,c,n in [(kept,GRAY,"Kept"),(d.removed_unparseable_or_negative,ORANGE,"Blank count"),
                 (d.removed_unknown_county+d.removed_impossible_counts,BLUE,"Unknown county or impossible count")]:
    ax.bar(x,vals/1e6,0.65,bottom=bot,color=c,label=n,zorder=3,edgecolor="white",linewidth=1); bot+=vals/1e6
for xi,p in zip(x,d.pct_removed): ax.text(xi,bot[xi]+0.4,f"{p:.1f}%",ha="center",fontsize=8,color=TXT)
ax.set_xticks(x,d.year); ax.set_ylabel("Raw EAGLE-I rows (millions)"); ax.set_ylim(0,33)
ax.grid(axis="y",color=GRID,zorder=0); ax.legend(frameon=False,fontsize=7.5,loc="lower left")
title(ax,"Rows kept and removed (% removed)")
m=f"{E}/blank_counts_by_month.csv"
if os.path.exists(m):
    b=pd.read_csv(m); ax=axs[1]
    ax.bar(np.arange(len(b)),b.pct_blank,0.75,color=ORANGE,zorder=3)
    ax.set_xticks(np.arange(0,len(b),3),[s for s in b.ym][::3],rotation=0,fontsize=7.5)
    ax.set_ylabel("% of rows with a blank count"); ax.grid(axis="y",color=GRID,zorder=0)
    title(ax,"Blank counts by month, 2020-2021 (none from 2022)")
fig.tight_layout(); fig.savefig(f"{OUT}/data_cleaning.png"); plt.close(fig)

# 72 scenarios: model and gust-rule net value by crew cost x value per customer-hour
d=pd.read_csv(f"{E}/v_09_sensitivity.csv")
vals=sorted(d.value_per_customer_hour.unique()); costs=sorted(d.crew_cost_usd.unique())
fig,ax=plt.subplots(figsize=(8,4.2),dpi=150)
M=np.zeros((len(vals),len(costs)))
for i,v in enumerate(vals):
    for j,c in enumerate(costs):
        g=d[(d.value_per_customer_hour==v)&(d.crew_cost_usd==c)]
        M[i,j]=g.model_net_musd.median()
        k=(g.model_net_musd>0).sum()
        mt="$0M" if round(M[i,j])==0 else f"{'+' if M[i,j]>0 else '−'}${abs(M[i,j]):,.0f}M"
        ax.text(j,i,f"model {mt}\ngust rule −${abs(g.wind_rule_net_musd.median()):,.0f}M\nmodel > 0 in {k} of {len(g)}",
                ha="center",va="center",fontsize=8,color=TXT)
lim=np.abs(M).max()
from matplotlib.colors import TwoSlopeNorm, LinearSegmentedColormap
cmap=LinearSegmentedColormap.from_list("div",["#f9c9b0","#efefef","#9dc8f7"])
ax.imshow(M,cmap=cmap,norm=TwoSlopeNorm(0,-lim,lim),aspect="auto")
ax.set_xticks(range(len(costs)),[f"${c:,.0f}" for c in costs]); ax.set_yticks(range(len(vals)),[f"${v:,.0f}" for v in vals])
ax.set_xlabel("Cost of one crew for one day"); ax.set_ylabel("Value of one customer-hour avoided")
for s in ax.spines.values(): s.set_visible(False)
title(ax,"Net value in 2024, median over crew budget and speed-up (8 scenarios per cell)")
fig.tight_layout(); fig.savefig(f"{OUT}/sensitivity_grid.png"); plt.close(fig)
