#!/usr/bin/env python3

# TODO: Check that different versions are pulled correctly by using a different con_date
# TODO: Add a drop-down to the map so constraints and dates can be selected dynamically
# TODO: The auto-zoom needs to capture interconnectors too
# TODO: Add arrowheads to the interconnectors
# TODO: Stop markers overlapping
# TODO: Add coefficient markers to interconnectors
# TODO: Set up regions and FCAS constraints

import os
import pandas as pd
import geopandas as gpd
import folium
from folium.features import DivIcon
from nemosis import dynamic_data_compiler



# Change these inputs
con_id = 'V^^V_NIL_KGTS'
con_date = '2026/01/01'
raw_data_cache = './raw_data_cache'

# Date bounds are needed for nemosis to pull NEM data
start_date = con_date + ' 00:00:00'
end_date = con_date + ' 00:05:00'

# Initialise the Folium map
m = folium.Map(tiles="Cartodb dark_matter")



"""
Retrieve the data for, and draw, the transmission network
The source is the Geoscience Australia WFS server for electricity infrastrucutre
The map is called National_Electricity_Infrastructure (MapServer)
The layer is called Electricity Transmission Lines
"""
if not os.path.exists('./raw_data_cache/nemgeodata_lines.geojson'):
    df_tmp = gpd.read_file('https://services.ga.gov.au/gis/services/National_Electricity_Infrastructure/MapServer/WFSServer?request=GetFeature&service=WFS&version=1.1.0&outputFormat=GML3&typeName=National_Electricity_Infrastructure:Electricity_Transmission_Lines')
    df_tmp = df_tmp[df_tmp['STATE'].isin(['South Australia', 'Victoria', 'Tasmania', 'New South Wales', 'Australian Capital Territory', 'Queensland'])]
    df_tmp = df_tmp[df_tmp['CAPACITYKV'] >= 66]
    df_tmp.to_file(filename='./raw_data_cache/nemgeodata_lines.geojson', driver='GeoJSON')

df_lines = gpd.read_file('./raw_data_cache/nemgeodata_lines.geojson')

# Use the same kV colour mapping as AEMO's Map (https://www.aemo.com.au/aemo/apps/visualisations/map.html)
kv_palette = {66:'brown'
             ,132:'red'
             ,110:'red'
             ,220:'blue'
             ,275:'pink'
             ,330:'orange'
             ,500:'yellow'}
df_lines['Stroke Colour'] = df_lines['CAPACITYKV'].map(kv_palette)

m = df_lines.explore(m=m
                     ,color=df_lines['Stroke Colour']
                     ,tooltip=['NAME'
                               ,'STATE'
                               ,'CAPACITYKV'
                               ,'CLASS'])



"""
Retrieve the constraint data from MMS tables
Concatenate into a single dataframe with all coefficients for all term types
Currently only energy constraints are being retrieved - To get the FCAS constraints, uncomment the region table pulls...
    and change which concatenate line is commented out 
"""
#df_con_region = dynamic_data_compiler(start_date, end_date, 'SPDREGIONCONSTRAINT', raw_data_cache, filter_cols=['GENCONID'], filter_values=([con_id],))
df_con_conn = dynamic_data_compiler(start_date, end_date, 'SPDCONNECTIONPOINTCONSTRAINT', raw_data_cache, filter_cols=['BIDTYPE', 'GENCONID'], filter_values=(['ENERGY'],[con_id]))
df_con_ic = dynamic_data_compiler(start_date, end_date, 'SPDINTERCONNECTORCONSTRAINT', raw_data_cache, filter_cols=['GENCONID'], filter_values=([con_id],))

# Create an empty column in the interconnector dataframe so columns are consistent across the three dataframes
df_con_ic.insert(len(df_con_ic.columns), 'BIDTYPE', 'ENERGY', allow_duplicates=False)

# Create a column in each dataframe specifying the type of object its describing
#df_con_region.insert(0, 'TERMTYPE', 'REGION', allow_duplicates=False)
df_con_conn.insert(0, 'TERMTYPE', 'CONNECTIONPOINT', allow_duplicates=False)
df_con_ic.insert(0, 'TERMTYPE', 'INTERCONNECTOR', allow_duplicates=False)

#df_con_region.rename(columns={'REGIONID': 'OBJECTID'}, inplace=True)
df_con_conn.rename(columns={'CONNECTIONPOINTID': 'OBJECTID'}, inplace=True)
df_con_ic.rename(columns={'INTERCONNECTORID': 'OBJECTID'}, inplace=True)

# Concatenate all three dataframes into one
#df_con_coef = pd.concat([df_con_region, df_con_ic, df_con_conn])
df_con_coef = pd.concat([df_con_ic, df_con_conn])

# Only keep the latest version of the constraint
df_con_coef = df_con_coef.sort_values(by=['OBJECTID', 'VERSIONNO']).drop_duplicates(subset='OBJECTID', keep='last')



"""
Retrieve the plant MMS standing data, retrieve the plant geographical data, and merge
Draw the constraint term objects
The DUID standing data source is the MMS table DUDETAIL
The DUID geographic data source is Rosetta Network Map (https://renewables.networkmap.energy/)
An alternate DUID standing data source is AEMO's Generators and Scheduled Loads spreadsheet - using this will require...
    some reconfiguration of the script
An alternate geographic data source is the Geoscience Australia WFS server for electricity infrastrucutre, using the...
    National_Electricity_Infrastructure (MapServer) map, and Major Power Stations layer - using this will require...
    some reconfiguration of the script 
"""
# Only pull DUIDs which are in the relevant constraint
con_cp = df_con_coef['OBJECTID'].unique()
df_dudetail = dynamic_data_compiler(start_date, end_date, 'DUDETAIL', raw_data_cache, filter_cols=['CONNECTIONPOINTID'], filter_values=(con_cp,))
# Only keep the latest version of the standing data
df_dudetail = df_dudetail.sort_values(by=['DUID', 'VERSIONNO']).drop_duplicates(subset='DUID', keep='last')

## Alternate data source for DUID standing data
# df_duid = static_table('Generators and Scheduled Loads', raw_data_cache)
# df_duid = df_duid[df_duid['Classification'] != 'Non-Scheduled']

if not os.path.exists('./raw_data_cache/nemgeodata_duid.geojson'):
    df_tmp = gpd.read_file('https://renewables.networkmap.energy/Network%20Map%20Renewables%20November%202025.geojson')
    df_tmp = df_tmp[df_tmp['Region'].isin(['SA1', 'VIC1', 'NSW1', 'TAS1', 'QLD1'])]
    df_tmp.to_file(filename='./raw_data_cache/nemgeodata_duid.geojson', driver='GeoJSON')

df_geo = gpd.read_file('./raw_data_cache/nemgeodata_duid.geojson')
df_geo = df_geo[df_geo['Dispatch Type'].isin(['S', 'SS'])]
# Remove the weird duplicates
df_geo = df_geo[df_geo['Match Type'] == '']

## Alternate data source for station geographical data
# df_stations = gpd.read_file('https://services.ga.gov.au/gis/services/National_Electricity_Infrastructure/MapServer/WFSServer?request=GetFeature&service=WFS&version=1.1.0&outputFormat=GML3&typeName=National_Electricity_Infrastructure:Major_Power_Stations')
# df_stations = df_stations[df_stations['STATE'].isin(['South Australia', 'Victoria', 'Tasmania', 'New South Wales', 'Australian Capital Territory', 'Queensland'])]

df_geo = df_geo.merge(df_dudetail, on='DUID', how='right')

df_geo = df_geo.merge(df_con_coef, left_on='CONNECTIONPOINTID', right_on='OBJECTID', how='right')

# Draw general direction arrows for interconnector flows, rather than highlighting the actual lines
line_coord = {'V-SA':[[-37.7360, 141.3062],[-37.5446,140.6195]]
             ,'V-S-MNSP1':[[-34.3797,141.2512],[-34.3389,140.6360]]
             ,'VIC1-NSW1':[[-36.1911,147.1948],[-35.7421,147.6233]]
             ,'N-Q-MNSP1':[[-28.5218,153.3307],[-28.0235,153.1055]]
             ,'NSW1-QLD1':[[-28.9745,150.8423],[-28.3382,150.6940]]
             ,'T-V-MNSP1':[[-41.0876,146.8433],[-38.3675,146.8103]]}
df_geo['Arrow Coord'] = df_geo['OBJECTID'].map(line_coord)

fuel_palette = {'Fossil - Brown Coal':'brown'
               ,'Fossil - Black Coal':'black'
               ,'Fossil - Natural Gas':'red'
               ,'Fossil - Natural Gas Pipeline':'red'
               ,'Fossil - Coal Seam Methane':'red'
               ,'Fossil - Diesel':'red'
               ,'Renewable Biomass or Waste - Landfill Gas':'red'
               ,'Renewable Biomass or Waste - Wood Waste':'red'
               ,'Hydro - Water':'blue'
               ,'Other - Other':'purple'
               ,'Wind - Wind':'green'
               ,'Solar - Solar':'orange'
               ,'Geothermal - Other':'turquoise'}
df_geo['Icon Colour'] = df_geo['Fuel Type'].map(fuel_palette)

fuel_icon = {'Fossil - Brown Coal':'fa-solid fa-industry'
            ,'Fossil - Black Coal':'fa-solid fa-industry'
            ,'Fossil - Natural Gas':'fa-solid fa-fire-flame-curved'
            ,'Fossil - Natural Gas Pipeline':'fa-solid fa-fire-flame-curved'
            ,'Fossil - Coal Seam Methane':'fa-solid fa-fire-flame-curved'
            ,'Fossil - Diesel':'fa-solid fa-fire-flame-curved'
            ,'Renewable Biomass or Waste - Landfill Gas':'fa-solid fa-fire-flame-curved'
            ,'Renewable Biomass or Waste - Wood Waste':'fa-solid fa-fire-flame-curved'
            ,'Hydro - Water':'fa-solid fa-droplet'
            ,'Other - Other':'fa-solid fa-battery-full'
            ,'Wind - Wind':'fa-solid fa-wind'
            ,'Solar - Solar':'fa-solid fa-solar-panel'
            ,'Geothermal - Other':'fa-solid fa-bolt'}
df_geo['Icon Image'] = df_geo['Fuel Type'].map(fuel_icon)

# Have the map automatically zoom to just the geographic area with the relevant objects
sw = (df_geo['geometry'].y.min(), df_geo['geometry'].x.min())
ne = (df_geo['geometry'].y.max(), df_geo['geometry'].x.max())
m.fit_bounds([sw, ne])

for index, row in df_geo.iterrows():

    # Add text labels next to the icons with the DUID's coefficient in the constraint equation
    if not row['geometry'] is None:
        coef_coord = (row['geometry'].y, row['geometry'].x)
        if row['FACTOR'] > 0:
            factor_colour = 'red'
        else:
            factor_colour = 'green'

        html_marker = f"""
                <div style="font-size:20px; color:{row['Icon Colour']}"><i class='{row['Icon Image']}'></i></div>
                <div style="font-size:15pt; color:{factor_colour}">{row['FACTOR']}</div>
                """

        html_tooltip = f"""
                <br><b>Name:                    </b>{row['Site Name']}</br>
                <br><b>Region:                  </b>{row['Region']}</br>
                <br><b>Owner:                   </b>{row['Owner']}</br>
                <br><b>Fuel:                    </b>{row['Fuel Type']}</br>
                <br><b>Dispatch Type:           </b>{row['Dispatch Type']}</br>
                <br><b>Nameplate Capacity (MW): </b>{row['Nameplate Capacity (MW)']}</br>
                <br><b>Storage Capacity (MWh):  </b>{row['Storage Capacity (MWh)']}</br>
                <br><b>Coefficient:             </b>{row['FACTOR']}</br>
                <br><b>Bid Type                 </b>{row['BIDTYPE']}</br>
                """

        folium.Marker(location=coef_coord,
                      icon=DivIcon(
                          icon_size=(100, 20),
                          icon_anchor=(5, 5),
                          html=html_marker),
                      tooltip=html_tooltip
                      ).add_to(m)

for index, row in df_geo[df_geo['TERMTYPE'] == 'INTERCONNECTOR'].iterrows():

    folium.PolyLine(locations=row['Arrow Coord'], color='green', weight=10).add_to(m)



m.save('./nem_constraint_map.html')