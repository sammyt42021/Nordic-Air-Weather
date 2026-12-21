"""Run: streamlit run src/nordic_pipeline/dashboard.py"""
from datetime import date
import os
import pandas as pd
import requests
import streamlit as st

st.set_page_config(page_title='Nordic Air & Weather',page_icon='🌦',layout='wide')
st.title('Nordic Air & Weather')
st.caption('Explore weather and air quality across four Nordic capitals · 2024–2025 · UTC days')

left,right=st.columns([1,2])
with left:
    city=st.selectbox('City',['stockholm','oslo','copenhagen','helsinki'],format_func=str.title)
with right:
    dates=st.date_input('Date range',value=(date(2024,1,1),date(2024,1,31)),min_value=date(2024,1,1),max_value=date(2025,12,31))
if not isinstance(dates,(tuple,list)) or len(dates)!=2:
    st.info('Select both a start and end date.')
    st.stop()
params=dict(city=city,start_date=dates[0].isoformat(),end_date=dates[1].isoformat())
api_url=os.environ.get('NORDIC_API_URL','http://127.0.0.1:8000').rstrip('/')

@st.cache_data(ttl=30,show_spinner=False)
def get_data(url,filters):
    results=[]
    with requests.Session() as client:
        for endpoint in ('daily','quality'):
            response=client.get(f'{url}/{endpoint}',params=filters,timeout=15)
            if not response.ok:
                raise RuntimeError(f'API returned {response.status_code}: {response.text[:300]}')
            results.append(response.json())
    return results

try:
    with st.spinner('Loading daily results…'):
        daily,quality=get_data(api_url,params)
except (requests.RequestException,RuntimeError) as error:
    st.error('The data service is unavailable. Start FastAPI and check that a Gold snapshot has been built.')
    with st.expander('Connection details'):
        st.code(str(error))
    st.stop()
if not daily['data']:
    st.info('No data has been loaded for this city and date range. Choose another selection or fetch the required period.')
    st.stop()

frame=pd.DataFrame(daily['data'])
frame['date']=pd.to_datetime(frame['date'])
# Include absent days on the chart axis, without inventing measurements.
chart=frame.set_index('date').reindex(pd.date_range(dates[0],dates[1],freq='D'))
chart.index.name='UTC date'
if quality['unloaded_days']:
    st.warning(f"{quality['unloaded_days']} requested day(s) have not been loaded. Summaries below cover loaded days only.")
a,b,c=st.columns(3)
a.metric('Loaded days',f"{quality['available_days']} / {quality['requested_days']}")
b.metric('Hours with both sources',quality['matched_hours'])
c.metric('Invalid values excluded',quality['invalid_values'])
col1,col2=st.columns(2)
with col1:
    st.subheader('Daily temperature (°C)')
    st.line_chart(chart[['temperature_mean_c']].rename(columns={'temperature_mean_c':'Temperature (°C)'}))
with col2:
    st.subheader('Daily PM2.5 (µg/m³)')
    st.line_chart(chart[['pm25_mean_ugm3']].rename(columns={'pm25_mean_ugm3':'PM2.5 (µg/m³)'}))
st.caption('Daily means use available valid hourly values. Missing values remain missing; check coverage below before interpreting a day.')
st.subheader('Data quality')
x,y,z=st.columns(3)
x.metric('Missing weather hours',quality['missing_weather_hours'])
y.metric('Missing air-quality hours',quality['missing_air_hours'])
z.metric('Duplicate source rows removed',quality['duplicate_rows_removed'])
labels={'temperature_2m':'Temperature','precipitation':'Precipitation','wind_speed_10m':'Wind speed','pm2_5':'PM2.5','nitrogen_dioxide':'Nitrogen dioxide'}
st.dataframe(pd.DataFrame([{'Variable':labels[k],'Missing or invalid hourly values':v} for k,v in quality['missing_or_invalid_values'].items()]),hide_index=True,width='stretch')
st.subheader('Daily results')
display_columns={'date':'Date (UTC)','temperature_mean_c':'Temperature (°C)','precipitation_total_mm':'Precipitation (mm)','wind_mean_ms':'Wind speed (m/s)','pm25_mean_ugm3':'PM2.5 (µg/m³)','no2_mean_ugm3':'NO₂ (µg/m³)'}
st.dataframe(frame[list(display_columns)].rename(columns=display_columns).round(2),hide_index=True,width='stretch')
st.caption('Precipitation totals are shown only when all 24 hours are valid. Counts refer to loaded UTC days.')
with st.expander('Daily coverage and complete results'):
    st.dataframe(frame,hide_index=True,width='stretch')
with st.expander('Data sources and processing details'):
    st.write('Weather: Open-Meteo / ERA5 reanalysis. Air quality: Open-Meteo / CAMS Europe. These are modelled grid values, not direct roadside measurements. Associations do not establish causation.')
    st.markdown('[Weather source](https://open-meteo.com/en/docs/historical-weather-api) · [Air-quality source and CAMS attribution](https://open-meteo.com/en/docs/air-quality-api)')
    st.json(daily['provenance'])
