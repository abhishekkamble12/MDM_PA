from pathlib import Path
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
R=Path('results'); C=Path('charts'); C.mkdir(exist_ok=True)
def load(name,cols): return pd.read_csv(R/(name+'.tsv'),sep='\t',header=None,names=cols,dtype={'id':str})
def save(fig,name): fig.tight_layout(); fig.savefig(C/(name+'.png'),dpi=180); plt.close(fig)
a=load('top_stations',['id','station','trips']).sort_values('trips'); fig,ax=plt.subplots(figsize=(10,8)); ax.barh(a.station.fillna(a.id)+' ('+a.id+')',a.trips); ax.set(xlabel='Trips',title='Top 20 start stations'); save(fig,'01_top_stations')
h=load('hourly',['day','hour','members','casual']); w=h[h.day=='weekday'].sort_values('hour'); fig,ax=plt.subplots(figsize=(10,5)); ax.plot(w.hour,w.members,marker='o',label='Members'); ax.plot(w.hour,w.casual,marker='o',label='Casual'); ax.set(xlabel='Local start hour',ylabel='Trips across weekdays',title='Weekday demand by rider type',xticks=range(24)); ax.legend(); save(fig,'02_weekday_demand')
d=load('durations',['bucket','trips']); fig,ax=plt.subplots(figsize=(9,5)); ax.bar(d.bucket,d.trips); ax.set(xlabel='Duration range in minutes',ylabel='Trips',title='Ride duration distribution'); save(fig,'03_ride_duration')
f=load('flows',['id','station','starts','ends','net_loss']); selected=pd.concat([f[f.net_loss<0].nsmallest(10,'net_loss'),f[f.net_loss>0].nlargest(10,'net_loss')]).sort_values('net_loss'); fig,ax=plt.subplots(figsize=(10,8)); ax.barh(selected.station.fillna(selected.id)+' ('+selected.id+')',selected.net_loss,color=['#3077a8' if v<0 else '#c65c35' for v in selected.net_loss]); ax.axvline(0,color='black',lw=0.8); ax.set(xlabel='Departures minus arrivals (trips)',title='Station net bike loss (+) and gain (-)'); save(fig,'04_station_flows')
r=load('rider_summary',['rider','trips','avg_minutes']); fig,ax=plt.subplots(figsize=(6,5)); ax.bar(r.rider,r.trips); ax.set(ylabel='Trips',title='Trips by rider type'); save(fig,'05_rider_types')
print('Rider totals and average minutes:\n',r.to_string(index=False)); print('Peak weekday hour by rider:',w.loc[w.members.idxmax(),'hour'],w.loc[w.casual.idxmax(),'hour']); print('Morning and evening combined demand peaks:',w.assign(total=w.members+w.casual).query('6<=hour<=11').sort_values('total',ascending=False).head(1).to_string(index=False),w.assign(total=w.members+w.casual).query('15<=hour<=21').sort_values('total',ascending=False).head(1).to_string(index=False)); print('Largest loss:\n',f.nlargest(5,'net_loss').to_string(index=False)); print('Largest gain:\n',f.nsmallest(5,'net_loss').to_string(index=False))
