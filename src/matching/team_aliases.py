"""
Team name aliases for Tier 1 matching.

Maps various team name spellings to Kalshi's standardized team codes.
Expand this dictionary as you encounter new team name variations.
"""

from typing import Optional

# NBA Team Aliases
NBA_ALIASES = {
    # Atlanta Hawks
    "atlanta hawks": "ATL",
    "hawks": "ATL",
    "atl hawks": "ATL",
    "atlanta": "ATL",
    
    # Boston Celtics
    "boston celtics": "BOS",
    "celtics": "BOS",
    "bos celtics": "BOS",
    "boston": "BOS",
    
    # Brooklyn Nets
    "brooklyn nets": "BKN",
    "nets": "BKN",
    "bkn nets": "BKN",
    "brooklyn": "BKN",
    
    # Charlotte Hornets
    "charlotte hornets": "CHA",
    "hornets": "CHA",
    "cha hornets": "CHA",
    "charlotte": "CHA",
    
    # Chicago Bulls
    "chicago bulls": "CHI",
    "bulls": "CHI",
    "chi bulls": "CHI",
    "chicago": "CHI",
    
    # Cleveland Cavaliers
    "cleveland cavaliers": "CLE",
    "cavaliers": "CLE",
    "cavs": "CLE",
    "cle cavaliers": "CLE",
    "cleveland": "CLE",
    "cle cavs": "CLE",
    
    # Dallas Mavericks
    "dallas mavericks": "DAL",
    "mavericks": "DAL",
    "mavs": "DAL",
    "dal mavericks": "DAL",
    "dallas": "DAL",
    "dal mavs": "DAL",
    
    # Denver Nuggets
    "denver nuggets": "DEN",
    "nuggets": "DEN",
    "den nuggets": "DEN",
    "denver": "DEN",
    
    # Detroit Pistons
    "detroit pistons": "DET",
    "pistons": "DET",
    "det pistons": "DET",
    "detroit": "DET",
    
    # Golden State Warriors
    "golden state warriors": "GSW",
    "warriors": "GSW",
    "gs warriors": "GSW",
    "gsw warriors": "GSW",
    "golden state": "GSW",
    "g.s. warriors": "GSW",
    "g s warriors": "GSW",
    
    # Houston Rockets
    "houston rockets": "HOU",
    "rockets": "HOU",
    "hou rockets": "HOU",
    "houston": "HOU",
    
    # Indiana Pacers
    "indiana pacers": "IND",
    "pacers": "IND",
    "ind pacers": "IND",
    "indiana": "IND",
    
    # LA Clippers
    "la clippers": "LAC",
    "los angeles clippers": "LAC",
    "clippers": "LAC",
    "lac clippers": "LAC",
    "l.a. clippers": "LAC",
    "l a clippers": "LAC",
    
    # LA Lakers
    "la lakers": "LAL",
    "los angeles lakers": "LAL",
    "lakers": "LAL",
    "lal lakers": "LAL",
    "l.a. lakers": "LAL",
    "l a lakers": "LAL",
    "los angeles l": "LAL",  # Common abbreviation
    
    # Memphis Grizzlies
    "memphis grizzlies": "MEM",
    "grizzlies": "MEM",
    "mem grizzlies": "MEM",
    "memphis": "MEM",
    "grizz": "MEM",
    
    # Miami Heat
    "miami heat": "MIA",
    "heat": "MIA",
    "mia heat": "MIA",
    "miami": "MIA",
    
    # Milwaukee Bucks
    "milwaukee bucks": "MIL",
    "bucks": "MIL",
    "mil bucks": "MIL",
    "milwaukee": "MIL",
    
    # Minnesota Timberwolves
    "minnesota timberwolves": "MIN",
    "timberwolves": "MIN",
    "twolves": "MIN",
    "min timberwolves": "MIN",
    
    # New Orleans Pelicans
    "new orleans pelicans": "NOP",
    "pelicans": "NOP",
    "nop pelicans": "NOP",
    
    # New York Knicks
    "new york knicks": "NYK",
    "knicks": "NYK",
    "nyk knicks": "NYK",
    
    # Oklahoma City Thunder
    "oklahoma city thunder": "OKC",
    "thunder": "OKC",
    "okc thunder": "OKC",
    
    # Orlando Magic
    "orlando magic": "ORL",
    "magic": "ORL",
    "orl magic": "ORL",
    
    # Philadelphia 76ers
    "philadelphia 76ers": "PHI",
    "76ers": "PHI",
    "sixers": "PHI",
    "phi 76ers": "PHI",
    
    # Phoenix Suns
    "phoenix suns": "PHX",
    "suns": "PHX",
    "phx suns": "PHX",
    
    # Portland Trail Blazers
    "portland trail blazers": "POR",
    "trail blazers": "POR",
    "blazers": "POR",
    "por trail blazers": "POR",
    
    # Sacramento Kings
    "sacramento kings": "SAC",
    "kings": "SAC",
    "sac kings": "SAC",
    
    # San Antonio Spurs
    "san antonio spurs": "SAS",
    "spurs": "SAS",
    "sas spurs": "SAS",
    
    # Toronto Raptors
    "toronto raptors": "TOR",
    "raptors": "TOR",
    "tor raptors": "TOR",
    
    # Utah Jazz
    "utah jazz": "UTA",
    "jazz": "UTA",
    "uta jazz": "UTA",
    
    # Washington Wizards
    "washington wizards": "WAS",
    "wizards": "WAS",
    "was wizards": "WAS",
}

# NFL Team Aliases
NFL_ALIASES = {
    # AFC East
    "buffalo bills": "BUF",
    "bills": "BUF",
    "miami dolphins": "MIA",
    "dolphins": "MIA",
    "new england patriots": "NE",
    "patriots": "NE",
    "pats": "NE",
    "new york jets": "NYJ",
    "jets": "NYJ",
    
    # AFC North
    "baltimore ravens": "BAL",
    "ravens": "BAL",
    "cincinnati bengals": "CIN",
    "bengals": "CIN",
    "cleveland browns": "CLE",
    "browns": "CLE",
    "pittsburgh steelers": "PIT",
    "steelers": "PIT",
    
    # AFC South
    "houston texans": "HOU",
    "texans": "HOU",
    "indianapolis colts": "IND",
    "colts": "IND",
    "jacksonville jaguars": "JAX",
    "jaguars": "JAX",
    "jags": "JAX",
    "tennessee titans": "TEN",
    "titans": "TEN",
    
    # AFC West
    "denver broncos": "DEN",
    "broncos": "DEN",
    "kansas city chiefs": "KC",
    "chiefs": "KC",
    "las vegas raiders": "LV",
    "raiders": "LV",
    "los angeles chargers": "LAC",
    "chargers": "LAC",
    
    # NFC East
    "dallas cowboys": "DAL",
    "cowboys": "DAL",
    "new york giants": "NYG",
    "giants": "NYG",
    "philadelphia eagles": "PHI",
    "eagles": "PHI",
    "washington commanders": "WAS",
    "commanders": "WAS",
    
    # NFC North
    "chicago bears": "CHI",
    "bears": "CHI",
    "detroit lions": "DET",
    "lions": "DET",
    "green bay packers": "GB",
    "packers": "GB",
    "minnesota vikings": "MIN",
    "vikings": "MIN",
    
    # NFC South
    "atlanta falcons": "ATL",
    "falcons": "ATL",
    "carolina panthers": "CAR",
    "panthers": "CAR",
    "new orleans saints": "NO",
    "saints": "NO",
    "tampa bay buccaneers": "TB",
    "buccaneers": "TB",
    "bucs": "TB",
    
    # NFC West
    "arizona cardinals": "ARI",
    "cardinals": "ARI",
    "los angeles rams": "LAR",
    "rams": "LAR",
    "san francisco 49ers": "SF",
    "49ers": "SF",
    "niners": "SF",
    "seattle seahawks": "SEA",
    "seahawks": "SEA",
}

# MLB Team Aliases
MLB_ALIASES = {
    # AL East
    "baltimore orioles": "BAL",
    "orioles": "BAL",
    "boston red sox": "BOS",
    "red sox": "BOS",
    "new york yankees": "NYY",
    "yankees": "NYY",
    "tampa bay rays": "TB",
    "rays": "TB",
    "toronto blue jays": "TOR",
    "blue jays": "TOR",
    
    # AL Central
    "chicago white sox": "CWS",
    "white sox": "CWS",
    "cleveland guardians": "CLE",
    "guardians": "CLE",
    "detroit tigers": "DET",
    "tigers": "DET",
    "kansas city royals": "KC",
    "royals": "KC",
    "minnesota twins": "MIN",
    "twins": "MIN",
    
    # AL West
    "houston astros": "HOU",
    "astros": "HOU",
    "los angeles angels": "LAA",
    "angels": "LAA",
    "oakland athletics": "OAK",
    "athletics": "OAK",
    "as": "OAK",
    "seattle mariners": "SEA",
    "mariners": "SEA",
    "texas rangers": "TEX",
    "rangers": "TEX",
    
    # NL East
    "atlanta braves": "ATL",
    "braves": "ATL",
    "miami marlins": "MIA",
    "marlins": "MIA",
    "new york mets": "NYM",
    "mets": "NYM",
    "philadelphia phillies": "PHI",
    "phillies": "PHI",
    "washington nationals": "WAS",
    "nationals": "WAS",
    "nats": "WAS",
    
    # NL Central
    "chicago cubs": "CHC",
    "cubs": "CHC",
    "cincinnati reds": "CIN",
    "reds": "CIN",
    "milwaukee brewers": "MIL",
    "brewers": "MIL",
    "pittsburgh pirates": "PIT",
    "pirates": "PIT",
    "st louis cardinals": "STL",
    "cardinals": "STL",
    
    # NL West
    "arizona diamondbacks": "ARI",
    "diamondbacks": "ARI",
    "dbacks": "ARI",
    "colorado rockies": "COL",
    "rockies": "COL",
    "los angeles dodgers": "LAD",
    "dodgers": "LAD",
    "san diego padres": "SD",
    "padres": "SD",
    "san francisco giants": "SF",
    "giants": "SF",
}

# NHL Team Aliases
NHL_ALIASES = {
    # Atlantic
    "boston bruins": "BOS",
    "bruins": "BOS",
    "buffalo sabres": "BUF",
    "sabres": "BUF",
    "detroit red wings": "DET",
    "red wings": "DET",
    "florida panthers": "FLA",
    "panthers": "FLA",
    "montreal canadiens": "MTL",
    "canadiens": "MTL",
    "habs": "MTL",
    "ottawa senators": "OTT",
    "senators": "OTT",
    "tampa bay lightning": "TBL",
    "lightning": "TBL",
    "toronto maple leafs": "TOR",
    "maple leafs": "TOR",
    "leafs": "TOR",
    
    # Metropolitan
    "carolina hurricanes": "CAR",
    "hurricanes": "CAR",
    "canes": "CAR",
    "columbus blue jackets": "CBJ",
    "blue jackets": "CBJ",
    "new jersey devils": "NJ",
    "devils": "NJ",
    "new york islanders": "NYI",
    "islanders": "NYI",
    "new york rangers": "NYR",
    "rangers": "NYR",
    "philadelphia flyers": "PHI",
    "flyers": "PHI",
    "pittsburgh penguins": "PIT",
    "penguins": "PIT",
    "pens": "PIT",
    "washington capitals": "WAS",
    "capitals": "WAS",
    "caps": "WAS",
    
    # Central
    "arizona coyotes": "ARI",
    "coyotes": "ARI",
    "chicago blackhawks": "CHI",
    "blackhawks": "CHI",
    "colorado avalanche": "COL",
    "avalanche": "COL",
    "avs": "COL",
    "dallas stars": "DAL",
    "stars": "DAL",
    "minnesota wild": "MIN",
    "wild": "MIN",
    "nashville predators": "NSH",
    "predators": "NSH",
    "preds": "NSH",
    "st louis blues": "STL",
    "blues": "STL",
    "winnipeg jets": "WPG",
    "jets": "WPG",
    
    # Pacific
    "anaheim ducks": "ANA",
    "ducks": "ANA",
    "calgary flames": "CGY",
    "flames": "CGY",
    "edmonton oilers": "EDM",
    "oilers": "EDM",
    "los angeles kings": "LA",
    "kings": "LA",
    "san jose sharks": "SJ",
    "sharks": "SJ",
    "seattle kraken": "SEA",
    "kraken": "SEA",
    "vancouver canucks": "VAN",
    "canucks": "VAN",
    "vegas golden knights": "VGK",
    "golden knights": "VGK",
}

# EPL Team Aliases (English Premier League)
EPL_ALIASES = {
    "arsenal": "ARS",
    "arsenal fc": "ARS",
    "aston villa": "AVL",
    "villa": "AVL",
    "bournemouth": "BOU",
    "afc bournemouth": "BOU",
    "brentford": "BRE",
    "brentford fc": "BRE",
    "brighton": "BHA",
    "brighton and hove albion": "BHA",
    "chelsea": "CHE",
    "chelsea fc": "CHE",
    "crystal palace": "CRY",
    "palace": "CRY",
    "everton": "EVE",
    "everton fc": "EVE",
    "fulham": "FUL",
    "fulham fc": "FUL",
    "liverpool": "LIV",
    "liverpool fc": "LIV",
    "luton town": "LUT",
    "luton": "LUT",
    "manchester city": "MCI",
    "man city": "MCI",
    "city": "MCI",
    "manchester united": "MUN",
    "man united": "MUN",
    "man utd": "MUN",
    "united": "MUN",
    "newcastle": "NEW",
    "newcastle united": "NEW",
    "nottingham forest": "NFO",
    "forest": "NFO",
    "sheffield united": "SHU",
    "sheffield": "SHU",
    "tottenham": "TOT",
    "tottenham hotspur": "TOT",
    "spurs": "TOT",
    "west ham": "WHU",
    "west ham united": "WHU",
    "wolves": "WOL",
    "wolverhampton": "WOL",
    "wolverhampton wanderers": "WOL",
}

# La Liga Team Aliases (Spanish Primera División)
LA_LIGA_ALIASES = {
    "barcelona": "BAR",
    "fc barcelona": "BAR",
    "barca": "BAR",
    "real madrid": "RMA",
    "madrid": "RMA",
    "atletico madrid": "ATM",
    "atleti": "ATM",
    "athletic bilbao": "ATH",
    "athletic club": "ATH",
    "bilbao": "ATH",
    "villarreal": "VIL",
    "villarreal cf": "VIL",
    "real betis": "BET",
    "betis": "BET",
    "celta vigo": "CEL",
    "celta": "CEL",
    "rayo vallecano": "RAY",
    "rayo": "RAY",
    "osasuna": "OSA",
    "ca osasuna": "OSA",
    "mallorca": "MAL",
    "rcd mallorca": "MAL",
    "real sociedad": "RSO",
    "sociedad": "RSO",
    "valencia": "VAL",
    "valencia cf": "VAL",
    "getafe": "GET",
    "getafe cf": "GET",
    "espanyol": "ESP",
    "rcd espanyol": "ESP",
    "alaves": "ALA",
    "deportivo alaves": "ALA",
    "girona": "GIR",
    "girona fc": "GIR",
    "sevilla": "SEV",
    "sevilla fc": "SEV",
    "leganes": "LEG",
    "cd leganes": "LEG",
    "las palmas": "LPA",
    "ud las palmas": "LPA",
    "valladolid": "VLL",
    "real valladolid": "VLL",
}

# Bundesliga Team Aliases (German Bundesliga)
BUNDESLIGA_ALIASES = {
    "bayern munich": "BAY",
    "bayern": "BAY",
    "fc bayern": "BAY",
    "bayer leverkusen": "B04",
    "leverkusen": "B04",
    "bayer 04": "B04",
    "eintracht frankfurt": "SGE",
    "frankfurt": "SGE",
    "borussia dortmund": "BVB",
    "dortmund": "BVB",
    "bvb": "BVB",
    "freiburg": "SCF",
    "sc freiburg": "SCF",
    "mainz": "M05",
    "mainz 05": "M05",
    "fsv mainz": "M05",
    "rb leipzig": "RBL",
    "leipzig": "RBL",
    "werder bremen": "SVW",
    "bremen": "SVW",
    "vfb stuttgart": "VFB",
    "stuttgart": "VFB",
    "borussia monchengladbach": "BMG",
    "monchengladbach": "BMG",
    "gladbach": "BMG",
    "wolfsburg": "WOB",
    "vfl wolfsburg": "WOB",
    "augsburg": "FCA",
    "fc augsburg": "FCA",
    "union berlin": "FCU",
    "fc union berlin": "FCU",
    "st pauli": "STP",
    "fc st pauli": "STP",
    "hoffenheim": "TSG",
    "tsg hoffenheim": "TSG",
    "heidenheim": "FCH",
    "fc heidenheim": "FCH",
    "holstein kiel": "KSV",
    "kiel": "KSV",
    "bochum": "BOC",
    "vfl bochum": "BOC",
}

# Serie A Team Aliases (Italian Serie A)
SERIE_A_ALIASES = {
    "napoli": "NAP",
    "ssc napoli": "NAP",
    "inter milan": "INT",
    "inter": "INT",
    "internazionale": "INT",
    "atalanta": "ATA",
    "atalanta bc": "ATA",
    "juventus": "JUV",
    "juve": "JUV",
    "roma": "ROM",
    "as roma": "ROM",
    "fiorentina": "FIO",
    "acf fiorentina": "FIO",
    "lazio": "LAZ",
    "ss lazio": "LAZ",
    "ac milan": "MIL",
    "milan": "MIL",
    "bologna": "BOL",
    "bologna fc": "BOL",
    "como": "COM",
    "como 1907": "COM",
    "torino": "TOR",
    "torino fc": "TOR",
    "udinese": "UDI",
    "udinese calcio": "UDI",
    "genoa": "GEN",
    "genoa cfc": "GEN",
    "hellas verona": "VER",
    "verona": "VER",
    "cagliari": "CAG",
    "cagliari calcio": "CAG",
    "parma": "PAR",
    "parma calcio": "PAR",
    "lecce": "LEC",
    "us lecce": "LEC",
    "empoli": "EMP",
    "empoli fc": "EMP",
    "venezia": "VEN",
    "venezia fc": "VEN",
    "monza": "MON",
    "ac monza": "MON",
}

# MLS Team Aliases (Major League Soccer)
MLS_ALIASES = {
    "atlanta united": "ATL",
    "atlanta united fc": "ATL",
    "austin fc": "ATX",
    "austin": "ATX",
    "charlotte fc": "CLT",
    "charlotte": "CLT",
    "chicago fire": "CHI",
    "chicago fire fc": "CHI",
    "fc cincinnati": "CIN",
    "cincinnati": "CIN",
    "colorado rapids": "COL",
    "rapids": "COL",
    "columbus crew": "CLB",
    "crew": "CLB",
    "fc dallas": "DAL",
    "dallas": "DAL",
    "dc united": "DC",
    "d.c. united": "DC",
    "houston dynamo": "HOU",
    "dynamo": "HOU",
    "inter miami": "MIA",
    "inter miami cf": "MIA",
    "la galaxy": "LAG",
    "galaxy": "LAG",
    "lafc": "LAF",
    "los angeles fc": "LAF",
    "minnesota united": "MIN",
    "minnesota united fc": "MIN",
    "cf montreal": "MTL",
    "montreal": "MTL",
    "nashville sc": "NSH",
    "nashville": "NSH",
    "new england revolution": "NE",
    "revolution": "NE",
    "new york city fc": "NYC",
    "nycfc": "NYC",
    "new york red bulls": "NYRB",
    "red bulls": "NYRB",
    "orlando city": "ORL",
    "orlando city sc": "ORL",
    "philadelphia union": "PHI",
    "union": "PHI",
    "portland timbers": "POR",
    "timbers": "POR",
    "real salt lake": "RSL",
    "salt lake": "RSL",
    "st louis city": "STL",
    "st. louis city sc": "STL",
    "san diego fc": "SD",
    "san diego": "SD",
    "san jose earthquakes": "SJ",
    "earthquakes": "SJ",
    "seattle sounders": "SEA",
    "sounders": "SEA",
    "sporting kansas city": "SKC",
    "sporting kc": "SKC",
    "toronto fc": "TOR",
    "vancouver whitecaps": "VAN",
    "whitecaps": "VAN",
}

# College Football Team Aliases (Top Programs & Power 5 Conferences)
CFB_ALIASES = {
    # SEC
    "alabama": "ALA",
    "alabama crimson tide": "ALA",
    "crimson tide": "ALA",
    "georgia": "UGA",
    "georgia bulldogs": "UGA",
    "bulldogs": "UGA",
    "lsu": "LSU",
    "lsu tigers": "LSU",
    "texas": "TEX",
    "texas longhorns": "TEX",
    "longhorns": "TEX",
    "oklahoma": "OU",
    "oklahoma sooners": "OU",
    "sooners": "OU",
    "florida": "FLA",
    "florida gators": "FLA",
    "gators": "FLA",
    "tennessee": "TENN",
    "tennessee volunteers": "TENN",
    "vols": "TENN",
    "auburn": "AUB",
    "auburn tigers": "AUB",
    "texas a&m": "TAMU",
    "texas am": "TAMU",
    "aggies": "TAMU",
    "ole miss": "MISS",
    "mississippi": "MISS",
    "rebels": "MISS",
    "missouri": "MIZ",
    "missouri tigers": "MIZ",
    "south carolina": "SC",
    "south carolina gamecocks": "SC",
    "gamecocks": "SC",
    "kentucky": "UK",
    "kentucky wildcats": "UK",
    "arkansas": "ARK",
    "arkansas razorbacks": "ARK",
    "razorbacks": "ARK",
    "mississippi state": "MSST",
    "miss state": "MSST",
    "vanderbilt": "VAN",
    "vanderbilt commodores": "VAN",
    
    # Big Ten
    "ohio state": "OSU",
    "ohio state buckeyes": "OSU",
    "buckeyes": "OSU",
    "michigan": "MICH",
    "michigan wolverines": "MICH",
    "wolverines": "MICH",
    "penn state": "PSU",
    "penn state nittany lions": "PSU",
    "nittany lions": "PSU",
    "oregon": "ORE",
    "oregon ducks": "ORE",
    "ducks": "ORE",
    "washington": "WASH",
    "washington huskies": "WASH",
    "huskies": "WASH",
    "usc": "USC",
    "southern california": "USC",
    "trojans": "USC",
    "ucla": "UCLA",
    "ucla bruins": "UCLA",
    "bruins": "UCLA",
    "wisconsin": "WIS",
    "wisconsin badgers": "WIS",
    "badgers": "WIS",
    "iowa": "IOWA",
    "iowa hawkeyes": "IOWA",
    "hawkeyes": "IOWA",
    "nebraska": "NEB",
    "nebraska cornhuskers": "NEB",
    "cornhuskers": "NEB",
    "michigan state": "MSU",
    "michigan state spartans": "MSU",
    "spartans": "MSU",
    "minnesota": "MINN",
    "minnesota golden gophers": "MINN",
    "golden gophers": "MINN",
    "maryland": "MD",
    "maryland terrapins": "MD",
    "terrapins": "MD",
    "rutgers": "RUT",
    "rutgers scarlet knights": "RUT",
    "indiana": "IND",
    "indiana hoosiers": "IND",
    "northwestern": "NW",
    "northwestern wildcats": "NW",
    "purdue": "PUR",
    "purdue boilermakers": "PUR",
    "boilermakers": "PUR",
    "illinois": "ILL",
    "illinois fighting illini": "ILL",
    
    # ACC
    "clemson": "CLEM",
    "clemson tigers": "CLEM",
    "florida state": "FSU",
    "fsu": "FSU",
    "florida state seminoles": "FSU",
    "seminoles": "FSU",
    "miami": "MIA",
    "miami hurricanes": "MIA",
    "hurricanes": "MIA",
    "north carolina": "UNC",
    "unc": "UNC",
    "tar heels": "UNC",
    "nc state": "NCST",
    "nc state wolfpack": "NCST",
    "wolfpack": "NCST",
    "virginia tech": "VT",
    "virginia tech hokies": "VT",
    "hokies": "VT",
    "louisville": "LOU",
    "louisville cardinals": "LOU",
    "duke": "DUKE",
    "duke blue devils": "DUKE",
    "blue devils": "DUKE",
    "virginia": "UVA",
    "virginia cavaliers": "UVA",
    "cavaliers": "UVA",
    "pittsburgh": "PITT",
    "pitt": "PITT",
    "pitt panthers": "PITT",
    "panthers": "PITT",
    "wake forest": "WAKE",
    "wake forest demon deacons": "WAKE",
    "georgia tech": "GT",
    "georgia tech yellow jackets": "GT",
    "yellow jackets": "GT",
    "boston college": "BC",
    "bc": "BC",
    "boston college eagles": "BC",
    "syracuse": "SYR",
    "syracuse orange": "SYR",
    "orange": "SYR",
    
    # Big 12
    "oklahoma state": "OKST",
    "oklahoma state cowboys": "OKST",
    "cowboys": "OKST",
    "kansas state": "KSU",
    "kansas state wildcats": "KSU",
    "texas tech": "TTU",
    "texas tech red raiders": "TTU",
    "red raiders": "TTU",
    "tcu": "TCU",
    "texas christian": "TCU",
    "horned frogs": "TCU",
    "baylor": "BAY",
    "baylor bears": "BAY",
    "west virginia": "WVU",
    "west virginia mountaineers": "WVU",
    "mountaineers": "WVU",
    "kansas": "KU",
    "kansas jayhawks": "KU",
    "jayhawks": "KU",
    "iowa state": "ISU",
    "iowa state cyclones": "ISU",
    "cyclones": "ISU",
    "ucf": "UCF",
    "central florida": "UCF",
    "knights": "UCF",
    "cincinnati": "CIN",
    "cincinnati bearcats": "CIN",
    "bearcats": "CIN",
    "byu": "BYU",
    "brigham young": "BYU",
    "cougars": "BYU",
    "houston": "HOU",
    "houston cougars": "HOU",
    
    # Pac-12 / Independents / Other Top Programs
    "notre dame": "ND",
    "notre dame fighting irish": "ND",
    "fighting irish": "ND",
    "stanford": "STAN",
    "stanford cardinal": "STAN",
    "cardinal": "STAN",
    "utah": "UTAH",
    "utah utes": "UTAH",
    "utes": "UTAH",
    "arizona state": "ASU",
    "asu": "ASU",
    "sun devils": "ASU",
    "arizona": "ARIZ",
    "arizona wildcats": "ARIZ",
    "colorado": "COLO",
    "colorado buffaloes": "COLO",
    "buffaloes": "COLO",
    "washington state": "WSU",
    "wsu": "WSU",
    "wazzu": "WSU",
    "oregon state": "ORST",
    "oregon state beavers": "ORST",
    "beavers": "ORST",
    "california": "CAL",
    "cal": "CAL",
    "cal bears": "CAL",
}

# College Basketball Team Aliases (Top Programs & Major Conferences)
CBB_ALIASES = {
    # Blue Bloods & Perennial Powers
    "duke": "DUKE",
    "duke blue devils": "DUKE",
    "north carolina": "UNC",
    "unc": "UNC",
    "tar heels": "UNC",
    "kansas": "KU",
    "kansas jayhawks": "KU",
    "jayhawks": "KU",
    "kentucky": "UK",
    "kentucky wildcats": "UK",
    "wildcats": "UK",
    "villanova": "NOVA",
    "villanova wildcats": "NOVA",
    "gonzaga": "GONZ",
    "gonzaga bulldogs": "GONZ",
    "bulldogs": "GONZ",
    "uconn": "CONN",
    "connecticut": "CONN",
    "huskies": "CONN",
    
    # Big Ten
    "purdue": "PUR",
    "purdue boilermakers": "PUR",
    "boilermakers": "PUR",
    "michigan state": "MSU",
    "michigan state spartans": "MSU",
    "spartans": "MSU",
    "illinois": "ILL",
    "illinois fighting illini": "ILL",
    "fighting illini": "ILL",
    "wisconsin": "WIS",
    "wisconsin badgers": "WIS",
    "badgers": "WIS",
    "indiana": "IND",
    "indiana hoosiers": "IND",
    "hoosiers": "IND",
    "ohio state": "OSU",
    "ohio state buckeyes": "OSU",
    "buckeyes": "OSU",
    "michigan": "MICH",
    "michigan wolverines": "MICH",
    "wolverines": "MICH",
    "iowa": "IOWA",
    "iowa hawkeyes": "IOWA",
    "hawkeyes": "IOWA",
    "maryland": "MD",
    "maryland terrapins": "MD",
    "terrapins": "MD",
    "northwestern": "NW",
    "northwestern wildcats": "NW",
    "penn state": "PSU",
    "penn state nittany lions": "PSU",
    "nittany lions": "PSU",
    "minnesota": "MINN",
    "minnesota golden gophers": "MINN",
    "nebraska": "NEB",
    "nebraska cornhuskers": "NEB",
    "rutgers": "RUT",
    "rutgers scarlet knights": "RUT",
    
    # Big 12
    "houston": "HOU",
    "houston cougars": "HOU",
    "cougars": "HOU",
    "baylor": "BAY",
    "baylor bears": "BAY",
    "bears": "BAY",
    "texas tech": "TTU",
    "texas tech red raiders": "TTU",
    "red raiders": "TTU",
    "kansas state": "KSU",
    "kansas state wildcats": "KSU",
    "iowa state": "ISU",
    "iowa state cyclones": "ISU",
    "cyclones": "ISU",
    "tcu": "TCU",
    "texas christian": "TCU",
    "horned frogs": "TCU",
    "oklahoma state": "OKST",
    "oklahoma state cowboys": "OKST",
    "west virginia": "WVU",
    "west virginia mountaineers": "WVU",
    "mountaineers": "WVU",
    "byu": "BYU",
    "brigham young": "BYU",
    "cincinnati": "CIN",
    "cincinnati bearcats": "CIN",
    "bearcats": "CIN",
    "ucf": "UCF",
    "central florida": "UCF",
    "knights": "UCF",
    
    # ACC
    "virginia": "UVA",
    "virginia cavaliers": "UVA",
    "cavaliers": "UVA",
    "miami": "MIA",
    "miami hurricanes": "MIA",
    "hurricanes": "MIA",
    "clemson": "CLEM",
    "clemson tigers": "CLEM",
    "tigers": "CLEM",
    "nc state": "NCST",
    "nc state wolfpack": "NCST",
    "wolfpack": "NCST",
    "syracuse": "SYR",
    "syracuse orange": "SYR",
    "orange": "SYR",
    "pittsburgh": "PITT",
    "pitt": "PITT",
    "pitt panthers": "PITT",
    "wake forest": "WAKE",
    "wake forest demon deacons": "WAKE",
    "demon deacons": "WAKE",
    "florida state": "FSU",
    "fsu": "FSU",
    "seminoles": "FSU",
    "louisville": "LOU",
    "louisville cardinals": "LOU",
    "cardinals": "LOU",
    "virginia tech": "VT",
    "virginia tech hokies": "VT",
    "hokies": "VT",
    "georgia tech": "GT",
    "georgia tech yellow jackets": "GT",
    "boston college": "BC",
    "bc": "BC",
    "notre dame": "ND",
    "notre dame fighting irish": "ND",
    "fighting irish": "ND",
    
    # SEC
    "tennessee": "TENN",
    "tennessee volunteers": "TENN",
    "vols": "TENN",
    "alabama": "ALA",
    "alabama crimson tide": "ALA",
    "crimson tide": "ALA",
    "auburn": "AUB",
    "auburn tigers": "AUB",
    "florida": "FLA",
    "florida gators": "FLA",
    "gators": "FLA",
    "arkansas": "ARK",
    "arkansas razorbacks": "ARK",
    "razorbacks": "ARK",
    "texas a&m": "TAMU",
    "texas am": "TAMU",
    "aggies": "TAMU",
    "mississippi state": "MSST",
    "miss state": "MSST",
    "ole miss": "MISS",
    "mississippi": "MISS",
    "rebels": "MISS",
    "missouri": "MIZ",
    "missouri tigers": "MIZ",
    "south carolina": "SC",
    "south carolina gamecocks": "SC",
    "gamecocks": "SC",
    "lsu": "LSU",
    "lsu tigers": "LSU",
    "georgia": "UGA",
    "georgia bulldogs": "UGA",
    "vanderbilt": "VAN",
    "vanderbilt commodores": "VAN",
    "commodores": "VAN",
    "texas": "TEX",
    "texas longhorns": "TEX",
    "longhorns": "TEX",
    "oklahoma": "OU",
    "oklahoma sooners": "OU",
    "sooners": "OU",
    
    # Pac-12 / West Coast
    "arizona": "ARIZ",
    "arizona wildcats": "ARIZ",
    "ucla": "UCLA",
    "ucla bruins": "UCLA",
    "bruins": "UCLA",
    "usc": "USC",
    "southern california": "USC",
    "trojans": "USC",
    "oregon": "ORE",
    "oregon ducks": "ORE",
    "ducks": "ORE",
    "washington": "WASH",
    "washington huskies": "WASH",
    "colorado": "COLO",
    "colorado buffaloes": "COLO",
    "buffaloes": "COLO",
    "utah": "UTAH",
    "utah utes": "UTAH",
    "utes": "UTAH",
    "stanford": "STAN",
    "stanford cardinal": "STAN",
    "arizona state": "ASU",
    "asu": "ASU",
    "sun devils": "ASU",
    "oregon state": "ORST",
    "oregon state beavers": "ORST",
    "washington state": "WSU",
    "wsu": "WSU",
    "california": "CAL",
    "cal": "CAL",
    "cal bears": "CAL",
    
    # Other Top Programs
    "creighton": "CREI",
    "creighton bluejays": "CREI",
    "bluejays": "CREI",
    "marquette": "MARQ",
    "marquette golden eagles": "MARQ",
    "golden eagles": "MARQ",
    "xavier": "XAV",
    "xavier musketeers": "XAV",
    "musketeers": "XAV",
    "saint mary's": "SMC",
    "st mary's": "SMC",
    "gaels": "SMC",
    "san diego state": "SDSU",
    "sdsu": "SDSU",
    "aztecs": "SDSU",
    "memphis": "MEM",
    "memphis tigers": "MEM",
    "dayton": "DAY",
    "dayton flyers": "DAY",
    "flyers": "DAY",
    "vcu": "VCU",
    "virginia commonwealth": "VCU",
    "rams": "VCU",
    "saint john's": "SJU",
    "st john's": "SJU",
    "red storm": "SJU",
    "providence": "PROV",
    "providence friars": "PROV",
    "friars": "PROV",
    "butler": "BUT",
    "butler bulldogs": "BUT",
    "seton hall": "SHU",
    "seton hall pirates": "SHU",
    "pirates": "SHU",
}

# Champions League Team Aliases (Major European Clubs)
UCL_ALIASES = {
    # England
    "manchester city": "MCI",
    "man city": "MCI",
    "liverpool": "LIV",
    "chelsea": "CHE",
    "arsenal": "ARS",
    "manchester united": "MUN",
    "man united": "MUN",
    "tottenham": "TOT",
    "spurs": "TOT",
    "newcastle": "NEW",
    "aston villa": "AVL",
    
    # Spain
    "real madrid": "RMA",
    "barcelona": "BAR",
    "barca": "BAR",
    "atletico madrid": "ATM",
    "atleti": "ATM",
    "sevilla": "SEV",
    "real sociedad": "RSO",
    "villarreal": "VIL",
    "athletic bilbao": "ATH",
    
    # Germany
    "bayern munich": "BAY",
    "bayern": "BAY",
    "borussia dortmund": "BVB",
    "dortmund": "BVB",
    "rb leipzig": "RBL",
    "leipzig": "RBL",
    "bayer leverkusen": "B04",
    "leverkusen": "B04",
    "eintracht frankfurt": "SGE",
    "frankfurt": "SGE",
    "union berlin": "FCU",
    
    # Italy
    "inter milan": "INT",
    "inter": "INT",
    "ac milan": "MIL",
    "milan": "MIL",
    "juventus": "JUV",
    "juve": "JUV",
    "napoli": "NAP",
    "roma": "ROM",
    "lazio": "LAZ",
    "atalanta": "ATA",
    
    # France
    "psg": "PSG",
    "paris saint-germain": "PSG",
    "paris sg": "PSG",
    "marseille": "OM",
    "olympique marseille": "OM",
    "monaco": "MON",
    "as monaco": "MON",
    "lyon": "OL",
    "olympique lyonnais": "OL",
    "lille": "LIL",
    "losc lille": "LIL",
    "lens": "RCL",
    "rc lens": "RCL",
    
    # Portugal
    "benfica": "SLB",
    "sl benfica": "SLB",
    "porto": "FCP",
    "fc porto": "FCP",
    "sporting": "SCP",
    "sporting cp": "SCP",
    "sporting lisbon": "SCP",
    "braga": "SCB",
    "sc braga": "SCB",
    
    # Netherlands
    "ajax": "AJA",
    "ajax amsterdam": "AJA",
    "psv": "PSV",
    "psv eindhoven": "PSV",
    "feyenoord": "FEY",
    "feyenoord rotterdam": "FEY",
    "az alkmaar": "AZ",
    "az": "AZ",
    
    # Belgium
    "club brugge": "CLB",
    "club bruges": "CLB",
    "anderlecht": "AND",
    "rsc anderlecht": "AND",
    "antwerp": "ANT",
    "royal antwerp": "ANT",
    
    # Scotland
    "celtic": "CEL",
    "celtic fc": "CEL",
    "rangers": "RAN",
    "rangers fc": "RAN",
    
    # Austria
    "red bull salzburg": "RBS",
    "salzburg": "RBS",
    "rb salzburg": "RBS",
    
    # Switzerland
    "young boys": "YB",
    "bsc young boys": "YB",
    
    # Turkey
    "galatasaray": "GAL",
    "fenerbahce": "FEN",
    "besiktas": "BES",
    
    # Ukraine
    "shakhtar donetsk": "SHK",
    "shakhtar": "SHK",
    "dynamo kyiv": "DYK",
    "dynamo kiev": "DYK",
    
    # Greece
    "olympiacos": "OLY",
    "olympiacos piraeus": "OLY",
    "panathinaikos": "PAO",
    
    # Czech Republic
    "sparta prague": "SPA",
    "sparta praha": "SPA",
    "slavia prague": "SLP",
    "slavia praha": "SLP",
    
    # Denmark
    "copenhagen": "FCK",
    "fc copenhagen": "FCK",
    
    # Croatia
    "dinamo zagreb": "DZG",
    "zagreb": "DZG",
    
    # Serbia
    "red star belgrade": "RSB",
    "crvena zvezda": "RSB",
}

# ========== NEW SPORTS ADDED MAY 2026 ==========

# IPL Team Aliases (Indian Premier League Cricket)
IPL_ALIASES = {
    # Current IPL Teams (2026)
    "mumbai indians": "MI",
    "mumbai": "MI",
    "mi": "MI",
    
    "chennai super kings": "CSK",
    "chennai": "CSK",
    "csk": "CSK",
    "super kings": "CSK",
    
    "kolkata knight riders": "KKR",
    "kolkata": "KKR",
    "kkr": "KKR",
    "knight riders": "KKR",
    
    "rajasthan royals": "RR",
    "rajasthan": "RR",
    "rr": "RR",
    "royals": "RR",
    
    "delhi capitals": "DC",
    "delhi": "DC",
    "dc": "DC",
    "capitals": "DC",
    
    "royal challengers bangalore": "RCB",
    "royal challengers bengaluru": "RCB",
    "bangalore": "RCB",
    "bengaluru": "RCB",
    "rcb": "RCB",
    "challengers": "RCB",
    
    "sunrisers hyderabad": "SRH",
    "sunrisers": "SRH",
    "hyderabad": "SRH",
    "srh": "SRH",
    
    "punjab kings": "PBKS",
    "punjab": "PBKS",
    "pbks": "PBKS",
    "kings": "PBKS",
    
    "gujarat titans": "GT",
    "gujarat": "GT",
    "gt": "GT",
    "titans": "GT",
    
    "lucknow super giants": "LSG",
    "lucknow": "LSG",
    "lsg": "LSG",
    "super giants": "LSG",
}

# International Cricket Team Aliases
CRICKET_ALIASES = {
    # Test Playing Nations
    "india": "IND",
    "australia": "AUS",
    "england": "ENG",
    "south africa": "SA",
    "new zealand": "NZ",
    "pakistan": "PAK",
    "sri lanka": "SL",
    "west indies": "WI",
    "bangladesh": "BAN",
    "afghanistan": "AFG",
    "ireland": "IRE",
    "zimbabwe": "ZIM",
    
    # Common Nicknames
    "aussies": "AUS",
    "kiwis": "NZ",
    "black caps": "NZ",
    "proteas": "SA",
    "windies": "WI",
    "men in blue": "IND",
    "three lions": "ENG",
}

# Rugby Union Team Aliases (International & Major Clubs)
RUGBY_ALIASES = {
    # Six Nations Teams
    "england": "ENG",
    "france": "FRA",
    "ireland": "IRE",
    "italy": "ITA",
    "scotland": "SCO",
    "wales": "WAL",
    
    # Other Tier 1 Nations
    "new zealand": "NZ",
    "all blacks": "NZ",
    "australia": "AUS",
    "wallabies": "AUS",
    "south africa": "SA",
    "springboks": "SA",
    "argentina": "ARG",
    "pumas": "ARG",
    
    # Tier 2 Nations
    "japan": "JPN",
    "fiji": "FIJ",
    "samoa": "SAM",
    "tonga": "TON",
    "georgia": "GEO",
    "romania": "ROU",
    "uruguay": "URU",
    "namibia": "NAM",
    "canada": "CAN",
    "usa": "USA",
    "united states": "USA",
    "chile": "CHI",
    "portugal": "POR",
    "spain": "ESP",
    
    # Common Nicknames
    "cherry blossoms": "JPN",
    "brave blossoms": "JPN",
    "flying fijians": "FIJ",
    "manu samoa": "SAM",
    "ikale tahi": "TON",
    "lelos": "GEO",
    "oaks": "ROU",
    "teros": "URU",
    "welwitschias": "NAM",
    "canucks": "CAN",
    "eagles": "USA",
    "condors": "CHI",
    "lobos": "POR",
}

# NOTE: The following sports use individual player/competitor names rather than team codes:
# - Tennis (ATP/WTA): Players identified by full names (e.g., "Novak Djokovic", "Aryna Sabalenka")
# - Golf (PGA Tour, LIV Golf): Players identified by full names (e.g., "Scottie Scheffler", "Rory McIlroy")
# - UFC/MMA: Fighters identified by full names (e.g., "Jon Jones", "Islam Makhachev")
# - Boxing: Fighters identified by full names
# - Formula 1: Drivers use 3-letter codes (e.g., VER=Verstappen, HAM=Hamilton, NOR=Norris)
#   but markets typically use full names
# - NASCAR: Drivers identified by full names or car numbers (e.g., "Kyle Larson", "#5")
# - Chess: Players identified by full names (e.g., "Magnus Carlsen", "Ding Liren")
# - Esports: Players/teams use handles (e.g., "Faker", "Team Liquid", "OG")
# - Horse Racing: Horses identified by names (e.g., "Golden Tempo", "Sovereignty")
# - Cycling: Riders identified by full names
#
# For these sports, the fuzzy matching (Tier 2) in the market mapping pipeline will handle
# matching based on the market title strings directly, without needing team code lookups.

# Special pseudo-team for 3-way markets (soccer/football)
# Tie is treated as a virtual "team" to fit into the existing 2-team architecture
# NOTE: Kalshi uses "TIE" as the ticker suffix (verified from live markets)
TIE_ALIASES = {
    "draw": "TIE",
    "tie": "TIE",
    "tied": "TIE",
    "draw result": "TIE",
}

# Combine all aliases
TEAM_ALIASES = {
    **NBA_ALIASES,
    **NFL_ALIASES,
    **MLB_ALIASES,
    **NHL_ALIASES,
    **EPL_ALIASES,
    **LA_LIGA_ALIASES,
    **BUNDESLIGA_ALIASES,
    **SERIE_A_ALIASES,
    **MLS_ALIASES,
    **CFB_ALIASES,
    **CBB_ALIASES,
    **UCL_ALIASES,
    **IPL_ALIASES,
    **CRICKET_ALIASES,
    **RUGBY_ALIASES,
    **TIE_ALIASES,  # Add tie support for 3-way markets (Kalshi uses "TIE" suffix)
}

# Sport-specific lookups for better performance
ALIASES_BY_SPORT = {
    # NBA
    "KXNBA": NBA_ALIASES,
    
    # NFL
    "KXNFL": NFL_ALIASES,
    
    # MLB
    "KXMLB": MLB_ALIASES,
    
    # NHL
    "KXNHL": NHL_ALIASES,
    
    # EPL (English Premier League)
    "KXEPLGAME": {**EPL_ALIASES, **TIE_ALIASES},
    "KXEPLTOTAL": {**EPL_ALIASES, **TIE_ALIASES},
    "KXEPLBTTS": {**EPL_ALIASES, **TIE_ALIASES},
    "KXEPLSPREAD": {**EPL_ALIASES, **TIE_ALIASES},
    "KXEPLGOAL": {**EPL_ALIASES, **TIE_ALIASES},
    
    # La Liga (Spanish Primera División)
    "KXLALIGAGAME": {**LA_LIGA_ALIASES, **TIE_ALIASES},
    "KXLALIGATOTAL": {**LA_LIGA_ALIASES, **TIE_ALIASES},
    "KXLALIGABTTS": {**LA_LIGA_ALIASES, **TIE_ALIASES},
    "KXLALIGASPREAD": {**LA_LIGA_ALIASES, **TIE_ALIASES},
    "KXLALIGAGOAL": {**LA_LIGA_ALIASES, **TIE_ALIASES},
    
    # Bundesliga (German Bundesliga)
    "KXBUNDESLIGAGAME": {**BUNDESLIGA_ALIASES, **TIE_ALIASES},
    "KXBUNDESLIGATOTAL": {**BUNDESLIGA_ALIASES, **TIE_ALIASES},
    "KXBUNDESLIGABTTS": {**BUNDESLIGA_ALIASES, **TIE_ALIASES},
    "KXBUNDESLIGASPREAD": {**BUNDESLIGA_ALIASES, **TIE_ALIASES},
    "KXBUNDESLIGAGOAL": {**BUNDESLIGA_ALIASES, **TIE_ALIASES},
    
    # Serie A (Italian Serie A)
    "KXSERIEAGAME": {**SERIE_A_ALIASES, **TIE_ALIASES},
    "KXSERIEATOTAL": {**SERIE_A_ALIASES, **TIE_ALIASES},
    "KXSERIEABTTS": {**SERIE_A_ALIASES, **TIE_ALIASES},
    "KXSERIEASPREAD": {**SERIE_A_ALIASES, **TIE_ALIASES},
    "KXSERIEAGOAL": {**SERIE_A_ALIASES, **TIE_ALIASES},
    
    # MLS (Major League Soccer)
    "KXMLSGAME": {**MLS_ALIASES, **TIE_ALIASES},
    "KXMLSTOTAL": {**MLS_ALIASES, **TIE_ALIASES},
    "KXMLSBTTS": {**MLS_ALIASES, **TIE_ALIASES},
    "KXMLSSPREAD": {**MLS_ALIASES, **TIE_ALIASES},
    "KXMLSGOAL": {**MLS_ALIASES, **TIE_ALIASES},
    
    # College Football
    "KXCFB": CFB_ALIASES,
    "KXNCAAF": CFB_ALIASES,
    
    # College Basketball
    "KXCBB": CBB_ALIASES,
    "KXNCAAB": CBB_ALIASES,
    "KXMARCHM": CBB_ALIASES,  # March Madness
    
    # Champions League
    "KXUCLGAME": {**UCL_ALIASES, **TIE_ALIASES},
    "KXUCLTOTAL": {**UCL_ALIASES, **TIE_ALIASES},
    "KXUCLBTTS": {**UCL_ALIASES, **TIE_ALIASES},
    "KXUCLSPREAD": {**UCL_ALIASES, **TIE_ALIASES},
    "KXUCLGOAL": {**UCL_ALIASES, **TIE_ALIASES},
    
    # Cricket - IPL
    "KXIPL": IPL_ALIASES,
    "KXCRICKET": CRICKET_ALIASES,
    "KXCRICKETMATCH": CRICKET_ALIASES,
    
    # Rugby
    "KXRUGBY": RUGBY_ALIASES,
    "KXRUGBYUNION": RUGBY_ALIASES,
    "KXRUGBYLEAGUE": RUGBY_ALIASES,
}


def get_team_code(team_name: str, sport: str = None, fuzzy_threshold: int = 85) -> str:
    """
    Get Kalshi team code for a team name with fuzzy matching fallback.
    
    Args:
        team_name: Cleaned team name (lowercase, no punctuation)
        sport: Optional sport series to narrow search
        fuzzy_threshold: Minimum similarity score (0-100) for fuzzy match (default: 85)
        
    Returns:
        Team code or None if not found
        
    Matching Strategy:
    1. Exact match in sport-specific aliases (if sport provided)
    2. Exact match in all aliases
    3. Fuzzy match in sport-specific aliases (if sport provided)
    4. Fuzzy match in all aliases
    """
    # Try exact match first (fast path)
    if sport and sport in ALIASES_BY_SPORT:
        # Search sport-specific aliases first
        exact_match = ALIASES_BY_SPORT[sport].get(team_name)
        if exact_match:
            return exact_match
    
    # Search all aliases
    exact_match = TEAM_ALIASES.get(team_name)
    if exact_match:
        return exact_match
    
    # Fuzzy matching fallback for typos
    try:
        from rapidfuzz import process, fuzz
        
        # Try sport-specific fuzzy match first
        if sport and sport in ALIASES_BY_SPORT:
            sport_aliases = ALIASES_BY_SPORT[sport]
            if sport_aliases:
                result = process.extractOne(
                    team_name,
                    sport_aliases.keys(),
                    scorer=fuzz.ratio,
                    score_cutoff=fuzzy_threshold
                )
                if result:
                    matched_name, score, _ = result
                    return sport_aliases[matched_name]
        
        # Try all aliases fuzzy match
        result = process.extractOne(
            team_name,
            TEAM_ALIASES.keys(),
            scorer=fuzz.ratio,
            score_cutoff=fuzzy_threshold
        )
        if result:
            matched_name, score, _ = result
            return TEAM_ALIASES[matched_name]
    
    except ImportError:
        # Rapidfuzz not installed, skip fuzzy matching
        pass
    
    return None


def add_team_alias(team_name: str, team_code: str, sport: str = None):
    """
    Add a new team alias at runtime.
    
    Args:
        team_name: Team name (will be lowercased)
        team_code: Kalshi team code
        sport: Optional sport series
    """
    team_name = team_name.lower()
    TEAM_ALIASES[team_name] = team_code
    
    if sport and sport in ALIASES_BY_SPORT:
        ALIASES_BY_SPORT[sport][team_name] = team_code



# ============================================================================
# TEAM CODE VALIDATION
# ============================================================================

# Official team codes verified from league sources (2026)
# Sources:
# - NBA: https://www.basketball-reference.com/teams/
# - NFL: https://en.wikipedia.org/wiki/Wikipedia:WikiProject_National_Football_League/National_Football_League_team_abbreviations
# - MLB: Official MLB team codes
# - NHL: Official NHL team codes

VALID_TEAM_CODES = {
    "KXNBA": {
        # NBA - All 30 teams (3-letter codes)
        "ATL", "BOS", "BKN", "CHA", "CHI", "CLE", "DAL", "DEN", "DET", "GSW",
        "HOU", "IND", "LAC", "LAL", "MEM", "MIA", "MIL", "MIN", "NOP", "NYK",
        "OKC", "ORL", "PHI", "PHX", "POR", "SAC", "SAS", "TOR", "UTA", "WAS"
    },
    "KXNFL": {
        # NFL - All 32 teams (2-3 letter codes)
        # AFC East
        "BUF", "MIA", "NE", "NYJ",
        # AFC North
        "BAL", "CIN", "CLE", "PIT",
        # AFC South
        "HOU", "IND", "JAX", "TEN",
        # AFC West
        "DEN", "KC", "LV", "LAC",
        # NFC East
        "DAL", "NYG", "PHI", "WAS",
        # NFC North
        "CHI", "DET", "GB", "MIN",
        # NFC South
        "ATL", "CAR", "NO", "TB",
        # NFC West
        "ARI", "LAR", "SF", "SEA"
    },
    "KXMLB": {
        # MLB - All 30 teams (2-3 letter codes)
        # AL East
        "BAL", "BOS", "NYY", "TB", "TOR",
        # AL Central
        "CWS", "CLE", "DET", "KC", "MIN",
        # AL West
        "HOU", "LAA", "OAK", "SEA", "TEX",
        # NL East
        "ATL", "MIA", "NYM", "PHI", "WAS",
        # NL Central
        "CHC", "CIN", "MIL", "PIT", "STL",
        # NL West
        "ARI", "COL", "LAD", "SD", "SF"
    },
    "KXNHL": {
        # NHL - All 32 teams (2-3 letter codes)
        # Atlantic
        "BOS", "BUF", "DET", "FLA", "MTL", "OTT", "TBL", "TOR",
        # Metropolitan
        "CAR", "CBJ", "NJ", "NYI", "NYR", "PHI", "PIT", "WAS",
        # Central
        "ARI", "CHI", "COL", "DAL", "MIN", "NSH", "STL", "WPG",
        # Pacific
        "ANA", "CGY", "EDM", "LA", "SJ", "SEA", "VAN", "VGK"
    }
}


def is_valid_team_code(team_code: str, sport: str) -> bool:
    """
    Validate that a team code is legitimate for the given sport.
    
    Args:
        team_code: Team code to validate (e.g., "GSW", "KC", "NYY")
        sport: Sport series ticker (e.g., "KXNBA", "KXNFL", "KXMLB", "KXNHL")
        
    Returns:
        True if the team code is valid for the sport, False otherwise
        
    Examples:
        >>> is_valid_team_code("GSW", "KXNBA")
        True  # Golden State Warriors
        
        >>> is_valid_team_code("GSW", "KXNFL")
        False  # GSW is not an NFL team
        
        >>> is_valid_team_code("XYZ", "KXNBA")
        False  # XYZ is not a valid NBA team
    """
    if sport not in VALID_TEAM_CODES:
        # Unknown sport, can't validate
        return True  # Allow unknown sports to pass
    
    return team_code in VALID_TEAM_CODES[sport]


def validate_team_code_pair(away_code: str, home_code: str, sport: str) -> tuple[bool, str]:
    """
    Validate a pair of team codes for a matchup.
    
    Args:
        away_code: Away team code
        home_code: Home team code
        sport: Sport series ticker
        
    Returns:
        Tuple of (is_valid, error_message)
        - (True, "") if valid
        - (False, "error message") if invalid
        
    Examples:
        >>> validate_team_code_pair("GSW", "LAL", "KXNBA")
        (True, "")
        
        >>> validate_team_code_pair("GSW", "GSW", "KXNBA")
        (False, "Teams are identical: GSW vs GSW")
        
        >>> validate_team_code_pair("XYZ", "LAL", "KXNBA")
        (False, "Invalid away team code: XYZ (sport: KXNBA)")
    """
    # Check if teams are identical
    if away_code == home_code:
        return False, f"Teams are identical: {away_code} vs {home_code}"
    
    # Check if sport is known
    if sport not in VALID_TEAM_CODES:
        # Unknown sport, can't validate codes
        return True, ""
    
    # Validate away team
    if not is_valid_team_code(away_code, sport):
        return False, f"Invalid away team code: {away_code} (sport: {sport})"
    
    # Validate home team
    if not is_valid_team_code(home_code, sport):
        return False, f"Invalid home team code: {home_code} (sport: {sport})"
    
    return True, ""


def get_valid_codes_for_sport(sport: str) -> set:
    """
    Get all valid team codes for a sport.
    
    Args:
        sport: Sport series ticker (e.g., "KXNBA", "KXNFL")
        
    Returns:
        Set of valid team codes, or empty set if sport unknown
        
    Example:
        >>> codes = get_valid_codes_for_sport("KXNBA")
        >>> "GSW" in codes
        True
        >>> len(codes)
        30  # NBA has 30 teams
    """
    return VALID_TEAM_CODES.get(sport, set())


def levenshtein_distance(s1: str, s2: str) -> int:
    """
    Calculate Levenshtein distance between two strings.
    
    The Levenshtein distance is the minimum number of single-character edits
    (insertions, deletions, or substitutions) required to change one string
    into another.
    
    Args:
        s1: First string
        s2: Second string
        
    Returns:
        Edit distance between the strings
        
    Examples:
        >>> levenshtein_distance("GSW", "GS")
        1  # One deletion
        
        >>> levenshtein_distance("LAL", "LAC")
        1  # One substitution
        
        >>> levenshtein_distance("BOS", "BKN")
        3  # Three substitutions
    """
    if len(s1) < len(s2):
        return levenshtein_distance(s2, s1)
    
    if len(s2) == 0:
        return len(s1)
    
    previous_row = range(len(s2) + 1)
    for i, c1 in enumerate(s1):
        current_row = [i + 1]
        for j, c2 in enumerate(s2):
            # Cost of insertions, deletions, or substitutions
            insertions = previous_row[j + 1] + 1
            deletions = current_row[j] + 1
            substitutions = previous_row[j] + (c1 != c2)
            current_row.append(min(insertions, deletions, substitutions))
        previous_row = current_row
    
    return previous_row[-1]


def calculate_similarity_score(invalid_code: str, valid_code: str) -> float:
    """
    Calculate similarity score between two team codes.
    
    Combines multiple similarity metrics:
    - Levenshtein distance (edit distance)
    - Prefix matching bonus
    - Length similarity
    
    Args:
        invalid_code: The invalid/query code
        valid_code: A valid team code to compare against
        
    Returns:
        Similarity score (0.0 to 1.0, higher is more similar)
        
    Examples:
        >>> calculate_similarity_score("GS", "GSW")
        0.95  # Very similar (prefix match + 1 edit)
        
        >>> calculate_similarity_score("LAL", "LAC")
        0.85  # Similar (1 edit, same length)
        
        >>> calculate_similarity_score("BOS", "MIA")
        0.0  # Not similar
    """
    invalid_upper = invalid_code.upper()
    valid_upper = valid_code.upper()
    
    # Calculate edit distance
    distance = levenshtein_distance(invalid_upper, valid_upper)
    max_len = max(len(invalid_upper), len(valid_upper))
    
    if max_len == 0:
        return 0.0
    
    # Base similarity from edit distance
    # Normalize to 0-1 range (1 = identical, 0 = completely different)
    base_similarity = 1.0 - (distance / max_len)
    
    # Bonus for prefix matching
    prefix_bonus = 0.0
    if valid_upper.startswith(invalid_upper):
        # Strong bonus for exact prefix match
        prefix_bonus = 0.3
    elif invalid_upper and valid_upper[0] == invalid_upper[0]:
        # Small bonus for matching first character
        prefix_bonus = 0.1
    
    # Bonus for similar length
    length_diff = abs(len(invalid_upper) - len(valid_upper))
    length_bonus = 0.1 if length_diff <= 1 else 0.0
    
    # Combine scores (cap at 1.0)
    total_score = min(1.0, base_similarity + prefix_bonus + length_bonus)
    
    return total_score


def suggest_similar_team_code(
    invalid_code: str,
    sport: str,
    max_suggestions: int = 5,
    min_similarity: float = 0.4
) -> list[tuple[str, float]]:
    """
    Suggest similar valid team codes for a potentially misspelled code.
    
    Uses fuzzy matching with Levenshtein distance and multiple similarity metrics.
    
    Args:
        invalid_code: The invalid team code
        sport: Sport series ticker
        max_suggestions: Maximum number of suggestions to return
        min_similarity: Minimum similarity score (0.0-1.0) to include
        
    Returns:
        List of tuples (team_code, similarity_score) sorted by similarity
        
    Examples:
        >>> suggest_similar_team_code("GS", "KXNBA")
        [('GSW', 0.95)]  # Golden State Warriors
        
        >>> suggest_similar_team_code("LA", "KXNBA")
        [('LAL', 0.85), ('LAC', 0.85)]  # Lakers and Clippers
        
        >>> suggest_similar_team_code("BOST", "KXNBA")
        [('BOS', 0.90)]  # Boston Celtics
        
        >>> suggest_similar_team_code("XYZ", "KXNBA")
        []  # No similar codes
    """
    if sport not in VALID_TEAM_CODES:
        return []
    
    valid_codes = VALID_TEAM_CODES[sport]
    
    # Calculate similarity for all valid codes
    similarities = []
    for code in valid_codes:
        score = calculate_similarity_score(invalid_code, code)
        if score >= min_similarity:
            similarities.append((code, score))
    
    # Sort by similarity (descending) and return top N
    similarities.sort(key=lambda x: x[1], reverse=True)
    return similarities[:max_suggestions]


def suggest_similar_team_code_simple(invalid_code: str, sport: str) -> list[str]:
    """
    Suggest similar valid team codes (simple version returning just codes).
    
    This is a convenience wrapper around suggest_similar_team_code that returns
    just the team codes without similarity scores.
    
    Args:
        invalid_code: The invalid team code
        sport: Sport series ticker
        
    Returns:
        List of similar valid codes (up to 5)
        
    Example:
        >>> suggest_similar_team_code_simple("GS", "KXNBA")
        ['GSW']  # Golden State Warriors
        
        >>> suggest_similar_team_code_simple("LA", "KXNBA")
        ['LAL', 'LAC']  # Lakers and Clippers
    """
    suggestions_with_scores = suggest_similar_team_code(invalid_code, sport)
    return [code for code, score in suggestions_with_scores]



# ============================================================================
# TEAM REBRAND / RELOCATION MAPPING
# ============================================================================

# Historical team code changes
# Format: (old_code, new_code, effective_date, sport)
TEAM_REBRAND_HISTORY = [
    # NFL
    ("OAK", "LV", "2020-01-01", "KXNFL"),  # Oakland Raiders → Las Vegas Raiders
    ("SD", "LAC", "2017-01-01", "KXNFL"),  # San Diego Chargers → LA Chargers
    ("STL", "LAR", "2016-01-01", "KXNFL"),  # St. Louis Rams → LA Rams
    
    # NBA
    ("NJN", "BKN", "2012-09-01", "KXNBA"),  # New Jersey Nets → Brooklyn Nets
    ("NOH", "NOP", "2013-04-01", "KXNBA"),  # New Orleans Hornets → Pelicans
    ("CHA", "CHH", "2004-01-01", "KXNBA"),  # Charlotte Hornets → Bobcats (temp)
    ("CHH", "CHA", "2014-05-01", "KXNBA"),  # Bobcats → Hornets (restored)
    
    # NHL
    ("PHX", "ARI", "2014-06-01", "KXNHL"),  # Phoenix Coyotes → Arizona Coyotes
    
    # MLB
    # (MLB teams rarely change codes)
]


def get_current_team_code(
    old_code: str,
    sport: str,
    as_of_date: str = None
) -> str:
    """
    Get the current team code for a potentially outdated code.
    
    Args:
        old_code: Potentially outdated team code
        sport: Sport series ticker
        as_of_date: Date to check (YYYY-MM-DD), defaults to today
        
    Returns:
        Current team code (may be same as old_code if no change)
        
    Examples:
        >>> get_current_team_code("OAK", "KXNFL")
        "LV"  # Oakland Raiders are now Las Vegas Raiders
        
        >>> get_current_team_code("LAL", "KXNBA")
        "LAL"  # Lakers haven't changed
    """
    from datetime import datetime
    
    if as_of_date is None:
        as_of_date = datetime.now().strftime("%Y-%m-%d")
    
    # Check rebrand history
    for old, new, effective_date, rebrand_sport in TEAM_REBRAND_HISTORY:
        if rebrand_sport == sport and old == old_code:
            # Check if rebrand is effective as of the given date
            if as_of_date >= effective_date:
                return new
    
    # No rebrand found, return original code
    return old_code


def normalize_team_code(
    team_code: str,
    sport: str,
    allow_historical: bool = True
) -> Optional[str]:
    """
    Normalize a team code to its current official code.
    
    Args:
        team_code: Team code to normalize
        sport: Sport series ticker
        allow_historical: If True, accept historical codes and convert them
        
    Returns:
        Normalized team code, or None if invalid
        
    Examples:
        >>> normalize_team_code("OAK", "KXNFL")
        "LV"  # Converts Oakland to Las Vegas
        
        >>> normalize_team_code("XYZ", "KXNFL")
        None  # Invalid code
    """
    # First, check if it's a current valid code
    if is_valid_team_code(team_code, sport):
        return team_code
    
    # If not valid, check if it's a historical code
    if allow_historical:
        current_code = get_current_team_code(team_code, sport)
        if current_code != team_code:
            # Found a rebrand
            if is_valid_team_code(current_code, sport):
                return current_code
    
    # Not valid and not historical
    return None
