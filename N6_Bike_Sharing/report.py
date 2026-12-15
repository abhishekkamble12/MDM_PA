from pathlib import Path
import re, html
import pandas as pd
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.lib.units import inch
from reportlab.lib.pagesizes import A4
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, Image, PageBreak
R=Path('results'); L=Path('logs'); C=Path('charts'); S=Path('screenshots')
styles=getSampleStyleSheet(); story=[]
def p(s,style='BodyText'): story.append(Paragraph(html.escape(str(s)),styles[style])); story.append(Spacer(1,5))
def h(s): p(s,'Heading2')
def table(df):
    data=[[Paragraph(html.escape(str(x)),styles['BodyText']) for x in df.columns]]+[[Paragraph(html.escape(str(x)),styles['BodyText']) for x in row] for row in df.itertuples(index=False,name=None)]
    widths=[(A4[0]-88)/len(df.columns)]*len(df.columns)
    t=Table(data,colWidths=widths,repeatRows=1,hAlign='LEFT'); t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#DCE9F1')),('VALIGN',(0,0),(-1,-1),'TOP'),('ROWBACKGROUNDS',(0,1),(-1,-1),[colors.white,colors.HexColor('#F3F6F8')]),('LINEBELOW',(0,0),(-1,0),0.6,colors.HexColor('#607D8B'))])); story.append(t); story.append(Spacer(1,8))
def load(n,c): return pd.read_csv(R/(n+'.tsv'),sep='\t',header=None,names=c,dtype={'ID':str,'Start ID':str,'End ID':str})
def image(path):
    i=Image(str(path)); scale=min((A4[0]-88)/i.imageWidth, (A4[1]-150)/i.imageHeight,1); i.drawWidth=i.imageWidth*scale; i.drawHeight=i.imageHeight*scale; story.append(i); story.append(Spacer(1,8))
p('N6 | Bike Sharing Demand Analysis','Title'); p('Hadoop HDFS, MapReduce, Pig and Hive | NYC, January–March 2024','Heading2'); p('Group 9 | Category: NON-CE | Problem Statement: N6 — Bike Sharing Demand'); table(pd.DataFrame([('Jarad Atharv Bhagvat','202301070004'),('Machale Suraj Satish','202301070018'),('Abhishek Kamble','202301070020'),('Golait Rajiv','202301070022')],columns=['Student Name','PRN']))
h('1. Objective and methodology'); p('Identify high-demand stations, weekday peaks, rider differences, duration distribution and net station bike flows. Normalize all CSV archive members; stage data and a deterministic 1% sample on HDFS; calculate station counts and hourly mean duration using two Streaming jobs; clean and rank routes using Pig; store valid rides in partitioned Hive Parquet; query and visualize actual outputs.')
h('2. Dataset and validation'); p('Citi Bike System Data, NYC trip histories, January–March 2024. https://citibikenyc.com/system-data'); p('Archives: https://s3.amazonaws.com/tripdata/202401-citibike-tripdata.csv.zip ; 202402-citibike-tripdata.csv.zip ; 202403-citibike-tripdata.csv.zip (same bucket). Record actual download date.')
q=load('quality',['Month','Input','Valid duration','Missing start','Missing end','Valid miss start','Valid miss end']); table(q.sort_values('Month')); p('Missing endpoint counts are measured both before and after duration filtering (1 to 1,440 minutes inclusive). Station analyses omit unknown IDs; hourly analysis retains them.')
audit_path=R/'station_normalization_audit.tsv'
if audit_path.exists():
    aud=pd.read_csv(audit_path,sep='\t')
    merged=int((aud['mapping_decision']=='MERGED_CONFIRMED').sum())
    p(f'Station ID Normalization: Evidence-based string normalization compared trailing-zero-truncated IDs against full-precision candidates using exact station name match and haversine coordinate distance (<= 150 m). Confirmed merges: {merged} station IDs.')
h('3. Hadoop and Pig implementation'); p('HDFS directories: raw, sample, output, warehouse. Upload requested 32 MiB blocks; replication changed from 1 to 2 and restored to 1. Verify actual metadata and fsck from logs. On a single DataNode, replication 2 is only a requested replication factor. MapReduce uses sum/count combiners and duration validation counters. Pig uses LOAD, FOREACH, FILTER, GROUP, ORDER, LIMIT and built-in functions.')
h('4. Scale test'); rows=[]
for job in ['station','duration']:
    for scale in ['sample','full']:
        log=(L/f'mr_{job}_{scale}.log').read_text(errors='replace'); values=[]
        for name in ['Map input records','Map output records','Reduce input records','Reduce output records']:
            m=re.findall(re.escape(name)+r'\s*=\s*([\d,]+)',log); values.append(m[-1] if m else 'Not found')
        t=re.findall(r'^real\s+([\d.]+)',log,re.M); rows.append([job,scale,t[-1] if t else 'Not found']+values)
table(pd.DataFrame(rows,columns=['Job','Scale','Seconds','Map in','Map out','Reduce in','Reduce out'])); p('Elapsed seconds are wall-clock job runtime including overhead. Compare each job with its own sample run. If a counter is missing, consult YARN and fill in before submission.')
ht_log = (L / 'hive_tables.log').read_text(errors='replace') if (L / 'hive_tables.log').exists() else ''
stations_type = 'MANAGED_TABLE' if re.search(r'Table Type:\s*\|?\s*MANAGED_TABLE\b', ht_log) else 'EXTERNAL_TABLE (pending ACID rerun)'
h('5. Hive and analytical findings'); p(f'External TSV raw_trips (EXTERNAL_TABLE), partitioned Parquet trips (partitioned by start month including 2023-12 for late-Dec trips ending in Jan 2024), and ORC stations ({stations_type}). Station dimension joins use normalized string station IDs. Weekly demand uses Monday-start weeks and RANK with ties.')
h('Q1. Top 20 departure stations'); top=load('top_stations',['ID','Station','Trips']).sort_values('Trips',ascending=False); table(top); p(f"Highest observed departure count: {top.iloc[0]['Station']} ({int(top.iloc[0]['Trips']):,} trips).")
h('Q2. Rider differences'); r=load('rider_summary',['Rider','Trips','Mean minutes']); r['Share %']=(100*r.Trips/r.Trips.sum()).round(2); r['Mean minutes']=r['Mean minutes'].round(2); table(r); p('Compare the observed rider shares and mean durations. The hourly chart shows the difference in weekday demand profiles.')
h('Q3. Weekday commute peaks'); w=load('hourly',['Day','Hour','Members','Casual']); w=w[w.Day=='weekday'].copy(); w['Total']=w.Members+w.Casual
for name,lo,hi in [('Morning',6,11),('Evening',15,21)]:
    v=w[w.Hour.between(lo,hi)].sort_values(['Total','Hour'],ascending=[False,True]).iloc[0]; p(f'{name} peak: {int(v.Hour):02d}:00 local time, {int(v.Total):,} trips across weekdays in the dataset.')
p('These windows were chosen before observing the results; demand counts aggregate all weekdays, including holidays.')
h('Q4. Ride duration distribution'); d=load('durations',['Minutes','Trips']); d['Share %']=(100*d.Trips/d.Trips.sum()).round(2); table(d); p('Bins are unequal in width; compare counts and shares rather than continuous histogram density.')
h('Q5. Station imbalance and rebalancing'); f=load('flows',['ID','Station','Starts','Ends','Net loss']); p('Positive net loss indicates a station with more starts than ends. Negative indicates more ends than starts.'); p('Top loss stations'); table(f[f['Net loss']>0].nlargest(10,'Net loss')); p('Top gain stations'); table(f[f['Net loss']<0].nsmallest(10,'Net loss')); p('Dispatch bikes from gain stations toward nearby loss stations before observed demand peaks; prioritize daily/peak imbalance, available bikes, destination dock capacity and transport distance. The historical totals are not real-time inventory or exact recommended transfer quantities.')
h('6. Top 20 routes from Pig'); table(load('pig_top20',['Start ID','End ID','Start','End','Trips']).sort_values('Trips',ascending=False)); h('7. Weekly ranking example'); a=load('weekly',['Week','ID','Station','Trips','Rank']); table(a.sort_values(['Week','Rank','ID']).head(15)); p('Complete weekly ranking is in results/weekly.tsv; boundary weeks may be incomplete.')
h('8. Visualizations');
for pic in sorted(C.glob('*.png')): p(pic.stem.replace('_',' ')); image(pic)
h('9. Execution evidence'); pics=sorted(x for x in S.glob('*') if x.suffix.lower() in ('.png','.jpg','.jpeg'))
if not pics: p('No screenshots supplied. Capture and add genuine screenshots before submission, then rerun this report generator.')
for pic in pics: p(pic.name); image(pic)
h('10. Conclusion and limitations'); p('The observed trip histories identify demand patterns and station imbalance, enabling a data-informed rebalancing policy. They do not capture unmet demand, live inventory, vehicle capacity or operator repositioning. Results cover only the selected three months, not year-round behavior.')
SimpleDocTemplate('N6_Bike_Sharing_Report.pdf',pagesize=A4,rightMargin=44,leftMargin=44,topMargin=40,bottomMargin=40).build(story)
print('Created N6_Bike_Sharing_Report.pdf')
