pub const GEO_LAT_MIN: f64 = -85.05112878;
pub const GEO_LAT_MAX: f64 = 85.05112878;
pub const GEO_LON_MIN: f64 = -180.0;
pub const GEO_LON_MAX: f64 = 180.0;
pub const GEO_EARTH_RADIUS_METERS: f64 = 6372797.560856;

pub fn validate_geo_coordinates(lon: f64, lat: f64) -> bool {
  lon >= GEO_LON_MIN && lon <= GEO_LON_MAX && lat >= GEO_LAT_MIN && lat <= GEO_LAT_MAX
}

pub fn interleave_26_bits(x: u64, y: u64) -> u64 {
  let mut result = 0u64;
  for bit in 0..26u64 {
    result |= ((x >> bit) & 1) << (2 * bit + 1);
    result |= ((y >> bit) & 1) << (2 * bit);
  }
  result
}

fn deinterleave_26_bits(value: u64) -> (u64, u64) {
  let mut x = 0u64;
  let mut y = 0u64;
  for bit in 0..26u64 {
    y |= ((value >> (2 * bit)) & 1) << bit;
    x |= ((value >> (2 * bit + 1)) & 1) << bit;
  }
  (x, y)
}

pub fn calculate_geo_score(lon: f64, lat: f64) -> f64 {
  let lon_range = GEO_LON_MAX - GEO_LON_MIN;
  let lat_range = GEO_LAT_MAX - GEO_LAT_MIN;
  let lon_fixed = (((lon - GEO_LON_MIN) / lon_range) * ((1u64 << 26) as f64)).floor() as u64;
  let lat_fixed = (((lat - GEO_LAT_MIN) / lat_range) * ((1u64 << 26) as f64)).floor() as u64;
  interleave_26_bits(lon_fixed, lat_fixed) as f64
}

pub fn decode_geo_score(score: f64) -> (f64, f64) {
  let score_int = score as u64;
  let (lon_fixed, lat_fixed) = deinterleave_26_bits(score_int);
  let max_val = 1u64 << 26;
  let lon = ((lon_fixed as f64 + 0.5) / max_val as f64) * (GEO_LON_MAX - GEO_LON_MIN) + GEO_LON_MIN;
  let lat = ((lat_fixed as f64 + 0.5) / max_val as f64) * (GEO_LAT_MAX - GEO_LAT_MIN) + GEO_LAT_MIN;
  (lon, lat)
}

pub fn geo_distance_meters(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
  let lat1r = lat1.to_radians();
  let lat2r = lat2.to_radians();
  let dlat = (lat2r - lat1r).to_radians();
  let dlon = (lon2 - lon1).to_radians();

  let a = (dlat / 2.0).sin().powi(2) + lat1r.cos() * lat2r.cos() * (dlon / 2.0).sin().powi(2);
  let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());
  GEO_EARTH_RADIUS_METERS * c
}

pub fn unit_to_meters_multiplier(unit: &str) -> Option<f64> {
  match unit.to_lowercase().as_str() {
    "m" => Some(1.0),
    "km" => Some(1000.0),
    "mi" => Some(1609.344),
    "ft" => Some(0.3048),
    _ => None,
  }
}

#[derive(Debug)]
pub struct GeoSearchQuery {
  pub key: String,
  pub center_lon: Option<f64>,
  pub center_lat: Option<f64>,
  pub from_member: Option<String>,
  pub radius: f64,
  pub unit: String,
  pub withdist: bool,
  pub withcoord: bool,
  pub sort_desc: bool,
  pub count: Option<usize>,
}

pub fn parse_geosearch_arguments(parts: &[String]) -> Option<GeoSearchQuery> {
  if parts.len() < 8 {
    return None; // Not enough arguments
  }

    let key = parts[1].clone();
    let mut index = 2usize;
    let mut center_lon = None;
    let mut center_lat = None;
    let mut from_member = None;

    match parts[index].to_uppercase().as_str() {
      "FROMMEMBER" => {
        if index + 1 >= parts.len() { return None; }
        from_member = Some(parts[index + 1].clone());
        index += 2;
      }
      "FROMLONLAT" => {
        if index + 2 >= parts.len() { return None; }
        center_lon = Some(parts[index + 1].parse().ok()?);
        center_lat = Some(parts[index + 2].parse().ok()?);
        index += 3;
      }
      _ => return None, // Missing required FROMMEMBER or FROMLONLAT
    }

    if index + 2 >= parts.len() || parts[index].to_uppercase() != "BYRADIUS" {
      return None; // Missing required BYRADIUS
    }

    if index + 2 >= parts.len() { return None; }

    let radius: f64 = parts[index + 1].parse().ok()?;
    let unit = parts[index + 2].clone();
    index += 3;

    let mut withdist = false;
    let mut withcoord = false;
    let mut sort_desc = false;
    let mut count = None;

    while index < parts.len() {
      match parts[index].to_uppercase().as_str() {
        "WITHDIST" => { withdist = true; index += 1; }
        "WITHCOORD" => { withcoord = true; index += 1; }
        "ASC" => { sort_desc = false; index += 1; }
        "DESC" => { sort_desc = true; index += 1; }
        "COUNT" if index + 1 < parts.len() => {
          count = Some(parts[index + 1].parse().ok()?);
          index += 2;
        }
        _ => return None, // Unrecognized option
      }
    }

    Some(GeoSearchQuery {
      key,
      center_lon,
      center_lat,
      from_member,
      radius,
      unit,
      withdist,
      withcoord,
      sort_desc,
      count,
    })
  }
}