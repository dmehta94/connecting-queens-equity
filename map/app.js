// Workshop map: Queens NTAs, census tracts, bus stops (or NTA circles at borough zoom),
// NTA picker, essential service picker, two switches (tract shading and weekday/Sunday service).
// Static: reads precomputed GeoJSON from data/ (built by scripts/build_map_data.py).

// Data version stamped on this script's tag by build_map_data.py; added to data fetches
// so a rebuild isn't hidden by the browser cache.
const DATA_VERSION = new URL(document.currentScript.src).searchParams.get("v");

const QUEENS_CENTER = [40.705, -73.82];
const SNAPSHOT_LABELS = { weekday: "weekday midday", sunday: "weekend midday" };

// Tract shading. Ordered single-hue scales (ColorBrewer Purples and Greens, 5 classes),
// light to dark; a value at a break falls in the higher class.
const MEASURES = {
  cars: {
    field: "vehicle_deficit_share",
    numerator: "vehicle_deficit_households",
    denominator: "households",
    title: "Darker = areas where more households are short on cars",
    breaks: [0.6, 0.7, 0.8, 0.9],
    labels: ["Under 60%", "60–70%", "70–80%", "80–90%", "90%+"],
    colors: ["#f2f0f7", "#cbc9e2", "#9e9ac8", "#756bb1", "#54278f"],
  },
  burden: {
    field: "burden_share",
    numerator: "burdened_households",
    denominator: "burden_households",
    title: "Darker = areas where more households spend 30% or more of income on housing",
    breaks: [0.3, 0.4, 0.5, 0.6],
    labels: ["Under 30%", "30–40%", "40–50%", "50–60%", "60%+"],
    colors: ["#edf8e9", "#bae4b3", "#74c476", "#31a354", "#006d2c"],
  },
};

// Served stops are colored by food_score: plate shares come in quarters, so one class per
// quarter. Darker = less food, matching the tracts' darker = more need. The "None" class
// also differs in outline (white ring vs. ink ring), so it reads without color.
// Light classes (ColorBrewer YlOrBr) carry an ink ring for light tracts; "None" is ink with
// a white ring for dark tracts.
const FOOD_CLASSES = [
  { score: 0, label: "None", fill: "#1C1C1A", ring: "#ffffff" },
  { score: 0.25, label: "A quarter plate", fill: "#d95f0e", ring: "#1C1C1A" },
  { score: 0.5, label: "Half a plate", fill: "#fe9929", ring: "#1C1C1A" },
  { score: 0.75, label: "Three quarters of a plate", fill: "#fec44f", ring: "#1C1C1A" },
  { score: 1, label: "A full plate", fill: "#fff7bc", ring: "#1C1C1A" },
];

// Below STOP_ZOOM (borough zoom), stops are replaced by one circle per NTA; the selected
// NTA's stops show at every zoom. At 13 one neighborhood fills most of the screen.
const STOP_ZOOM = 13;
// One size for every NTA circle, growing with zoom so they don't pile up when zoomed far out.
function ntaCircleRadius() {
  const zoom = map.getZoom();
  return zoom <= 10 ? 5 : zoom === 11 ? 7 : 9;
}

// NTA circles: share of the NTA's served stops with food_score 0. Same colors and direction
// as the stop classes (darker = less food); a share at a break falls in the higher class.
// NTAs with fewer than MIN_SERVED served stops get a hollow, dashed circle instead, as do
// NTAs with no households (parks, cemeteries, airports), so they don't stand in for where people live.
const MIN_SERVED = 5;
const noHouseholds = new Set(); // NTA codes with households = 0; filled when the NTAs load
const NTA_FOOD_CLASSES = [
  { min: 0, label: "Under 20%", fill: "#fff7bc", ring: "#1C1C1A" },
  { min: 0.2, label: "20–40%", fill: "#fec44f", ring: "#1C1C1A" },
  { min: 0.4, label: "40–60%", fill: "#fe9929", ring: "#1C1C1A" },
  { min: 0.6, label: "60–80%", fill: "#d95f0e", ring: "#1C1C1A" },
  { min: 0.8, label: "80% or more", fill: "#1C1C1A", ring: "#ffffff" },
];

// Libraries are yes/no at each stop: "None" matches food's "None", the other class is amber.
const LIBRARY_CLASSES = [
  { reached: false, label: "None", fill: "#1C1C1A", ring: "#ffffff" },
  { reached: true, label: "At least one", fill: "#fec44f", ring: "#1C1C1A" },
];

// Library circles have their own breaks: most NTAs have over 80% of served stops without a
// library, so food's breaks would paint nearly every circle the same.
const NTA_LIBRARY_CLASSES = [
  { min: 0, label: "Under 80%", fill: "#fff7bc", ring: "#1C1C1A" },
  { min: 0.8, label: "80% to under 90%", fill: "#fec44f", ring: "#1C1C1A" },
  { min: 0.9, label: "90% to under 100%", fill: "#d95f0e", ring: "#1C1C1A" },
  { min: 1, label: "100%: no served stop has one", fill: "#1C1C1A", ring: "#ffffff" },
];

// The map's Sunday snapshot shows weekend library access (see build_map_data.py).
const LIBRARY_WHEN = { weekday: "on a weekday", sunday: "on Saturday or Sunday" };

// A stop reaches a school if any level's count is above zero. Schools reuse the libraries' yes/no
// stop classes and circle breaks.
function reachesSchool(p) {
  return p.school_count_middle + p.school_count_high + p.school_count_both > 0;
}

// One entry per essential service in the picker. To add a layer: add its stop fields in
// build_map_data.py, an entry here, and an <option> in index.html.
//   lacks(p, snapshot): the stop has no access (counted for the summary and NTA circles)
//   stopClass(p, snapshot): the legend class that colors the stop
//   missing(snapshot): finishes "N of M served stops ..."
//   summaryNote (optional): a sentence added after that one in the panel
const SERVICES = {
  food: {
    lacks: (p) => p.food_score === 0,
    stopClass: (p) => foodClass(p.food_score),
    stopClasses: FOOD_CLASSES,
    ntaClasses: NTA_FOOD_CLASSES,
    missing: () => "have no nutritious, affordable food within a 5-minute walk",
    stopTitle: "Stops: nutritious, affordable food within a 5-minute walk",
    ntaTitle: "Neighborhoods: share of served stops with no nutritious, affordable food within a 5-minute walk",
    popupLines: (p) => [
      `Nutritious, affordable food within a 5-minute walk: ${foodClass(p.food_score).label.toLowerCase()}`,
      `Grocery and food stores within a 5-minute walk: ${p.food_store_count}`,
      `Other food retailers (convenience stores, pharmacies, dollar stores, Restaurant Meals Program restaurants): ${p.context_store_count}`,
    ],
    flagNote: "This stop is far from the mapped sidewalks, so this score is less reliable.",
  },
  libraries: {
    lacks: (p, snapshot) => !p[`library_${snapshot}`],
    stopClass: (p, snapshot) => LIBRARY_CLASSES[p[`library_${snapshot}`] ? 1 : 0],
    stopClasses: LIBRARY_CLASSES,
    ntaClasses: NTA_LIBRARY_CLASSES,
    missing: (snapshot) => `have no library open at midday ${LIBRARY_WHEN[snapshot]} within a 5-minute walk`,
    stopTitle: "Stops: open library within a 5-minute walk",
    ntaTitle: "Neighborhoods: share of served stops with no open library within a 5-minute walk",
    popupLines: (p, snapshot) => [
      `Library open at midday ${LIBRARY_WHEN[snapshot]} within a 5-minute walk: ${p[`library_${snapshot}`] ? "yes" : "no"}`,
    ],
    flagNote: "This stop is far from the mapped sidewalks, so this result is less reliable.",
  },
  schools: {
    lacks: (p) => !reachesSchool(p),
    stopClass: (p) => LIBRARY_CLASSES[reachesSchool(p) ? 1 : 0],
    stopClasses: LIBRARY_CLASSES,
    ntaClasses: NTA_LIBRARY_CLASSES,
    missing: () => "have no public school with any of grades 7 to 12 within a 5-minute walk",
    summaryNote: "Schools are the same on weekdays and weekends; the toggle only changes which stops have bus service.",
    stopTitle: "Stops: public school (grades 7 to 12) within a 5-minute walk",
    ntaTitle: "Neighborhoods: share of served stops with no public school (grades 7 to 12) within a 5-minute walk",
    popupLines: (p) => [
      "Public schools within a 5-minute walk:",
      `With middle school grades only (7 or 8): ${p.school_count_middle}`,
      `With high school grades only (9 to 12): ${p.school_count_high}`,
      `With both middle and high school grades: ${p.school_count_both}`,
    ],
    flagNote: "This stop is far from the mapped sidewalks, so this result is less reliable.",
  },
};

const state = { nta: "", service: "food", snapshot: "weekday", measure: "cars" };

const map = L.map("map", { preferCanvas: true, zoomControl: true }).setView(QUEENS_CENTER, 11);

L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
  attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
  maxZoom: 19,
}).addTo(map);

const picker = document.getElementById("nta-picker");
const summary = document.getElementById("summary");

let ntaLayer;
let tractLayer;
let stopLayer; // holds the stop markers drawn at the current zoom and selection
let circleLayer; // holds the NTA circles drawn at the current zoom and selection
let stopMarkers = [];
const ntaCircles = {};
let stops = [];
let ntaFeatures = [];
const ntaNames = {};

function getCss(name) {
  return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
}

function tractColor(value) {
  const { breaks, colors } = MEASURES[state.measure];
  let i = 0;
  while (i < breaks.length && value >= breaks[i]) i += 1;
  return colors[i];
}

function tractStyle(feature) {
  const value = feature.properties[MEASURES[state.measure].field];
  const inPick = !state.nta || feature.properties.nta2020 === state.nta;
  const noData = value === null || value === undefined;
  return {
    stroke: noData,
    color: getCss("--sand"),
    weight: 1,
    dashArray: "3 3",
    fillColor: noData ? getCss("--nodata") : tractColor(value),
    fillOpacity: inPick ? 0.72 : 0.3,
  };
}

function ntaStyle(feature) {
  const selected = feature.properties.nta2020 === state.nta;
  return {
    color: getCss("--ink"),
    opacity: selected ? 1 : 0.45,
    weight: selected ? 3 : 1,
    fillOpacity: 0,
  };
}

// The class at or below a score (food_score is rounded to 2 decimals in the data).
function foodClass(score) {
  let match = FOOD_CLASSES[0];
  for (const c of FOOD_CLASSES) if (score >= c.score) match = c;
  return match;
}

// The darkest class in every key is ink with a white ring.
function isDarkest(c) {
  return c.ring === "#ffffff";
}

function stopStyle(feature) {
  const served = feature.properties[state.snapshot];
  const inPick = !state.nta || feature.properties.nta2020 === state.nta;
  const access = SERVICES[state.service].stopClass(feature.properties, state.snapshot);
  return {
    radius: inPick ? 4 : 2.5,
    color: served ? access.ring : getCss("--unserved"),
    weight: served && !isDarkest(access) ? 1 : 1.5,
    fillColor: served ? access.fill : "#ffffff",
    fillOpacity: inPick ? 1 : 0.5,
    opacity: inPick ? 1 : 0.5,
  };
}

function formatShare(numerator, denominator) {
  return `${(100 * numerator / denominator).toFixed(1)}%`;
}

// NTA (or Queens) figures: sum tract counts, then divide. Never average tract shares.
function updateFigures() {
  const inArea = state.nta ? ntaFeatures.filter((f) => f.properties.nta2020 === state.nta) : ntaFeatures;
  document.getElementById("figures-place").textContent = state.nta ? ntaNames[state.nta] : "All of Queens";
  for (const [key, measure] of Object.entries(MEASURES)) {
    const num = inArea.reduce((sum, f) => sum + f.properties[measure.numerator], 0);
    const den = inArea.reduce((sum, f) => sum + f.properties[measure.denominator], 0);
    const value = document.getElementById(`fig-${key}`);
    const detail = document.getElementById(`fig-${key}-detail`);
    if (den === 0) {
      value.textContent = "No data";
      detail.textContent = "(no households)";
    } else {
      value.textContent = formatShare(num, den);
      detail.textContent = `(${num.toLocaleString("en-US")} of ${den.toLocaleString("en-US")} households)`;
    }
  }
}

function updateLegend() {
  const measure = MEASURES[state.measure];
  document.getElementById("legend-title").textContent = measure.title;
  const ramp = document.getElementById("ramp");
  ramp.replaceChildren(...measure.colors.map((color, i) => {
    const li = document.createElement("li");
    const swatch = document.createElement("span");
    swatch.className = "swatch";
    swatch.style.background = color;
    const label = document.createElement("span");
    label.textContent = measure.labels[i];
    li.append(swatch, label);
    return li;
  }));
  document.getElementById("cars-note").hidden = state.measure !== "cars";
}

function formatCount(n) {
  return n.toLocaleString("en-US");
}

// Stop and access counts per snapshot, keyed by NTA code ("" = all of Queens). Built once when
// the stops load; the panel, the NTA circles, and their popups all read this table, so their
// figures can't differ. Counts of served stops, never an average of scores.
const stopCounts = { weekday: {}, sunday: {} };

function emptyCounts() {
  return { stops: 0, served: 0, lacking: Object.fromEntries(Object.keys(SERVICES).map((key) => [key, 0])) };
}

function buildStopCounts() {
  for (const [snapshot, table] of Object.entries(stopCounts)) {
    for (const { properties: p } of stops) {
      for (const key of ["", p.nta2020]) {
        const c = (table[key] ??= emptyCounts());
        c.stops += 1;
        if (p[snapshot]) {
          c.served += 1;
          for (const [name, service] of Object.entries(SERVICES)) {
            if (service.lacks(p, snapshot)) c.lacking[name] += 1;
          }
        }
      }
    }
  }
}

function countsFor(nta) {
  return stopCounts[state.snapshot][nta] ?? emptyCounts();
}

function accessSentence(c) {
  const lacking = c.lacking[state.service];
  return `${formatCount(lacking)} of ${formatCount(c.served)} served stops (${Math.round(100 * lacking / c.served)}%) `
    + `${SERVICES[state.service].missing(state.snapshot)}.`;
}

function updateSummary() {
  const c = countsFor(state.nta);
  const place = state.nta ? ntaNames[state.nta] : "Queens";
  summary.textContent = c.stops === 0
    ? `${place}: no bus stops.`
    : `${place}: ${formatCount(c.served)} of ${formatCount(c.stops)} bus stops have scheduled local service at ${SNAPSHOT_LABELS[state.snapshot]}.`;
  const note = SERVICES[state.service].summaryNote;
  const sentence = c.served === 0 ? `${place}: no served stops in this snapshot.` : accessSentence(c);
  document.getElementById("access-summary").textContent = note ? `${sentence} ${note}` : sentence;
}

function legendItems(classes, dotFor) {
  return classes.map((c) => {
    const li = document.createElement("li");
    const dot = document.createElement("span");
    dot.className = "dot";
    Object.assign(dot.style, dotFor(c));
    const label = document.createElement("span");
    label.textContent = c.label;
    li.append(dot, label);
    return li;
  });
}

// Keys, titles, and notes for the picked essential service.
function fillAccessLegends() {
  const service = SERVICES[state.service];
  const ringStyle = (c) => ({
    background: c.fill,
    border: `${isDarkest(c) ? 2 : 1}px solid ${c.ring}`,
    boxShadow: isDarkest(c) ? `0 0 0 1px ${c.fill}` : "",
  });
  document.getElementById("stop-legend-title").textContent = service.stopTitle;
  document.getElementById("nta-legend-title").textContent = service.ntaTitle;
  for (const note of document.querySelectorAll("[data-service]")) {
    note.hidden = !note.dataset.service.split(" ").includes(state.service);
  }
  // Hollow stops: solid gray ring (stopStyle). Hollow NTA circles: dashed ink ring (circleStyle).
  const unserved = { label: "No scheduled local service in this snapshot" };
  document.getElementById("stop-legend").replaceChildren(...legendItems(
    [...service.stopClasses, unserved],
    (c) => (c === unserved
      ? { background: "#ffffff", border: "2px solid var(--unserved)" }
      : ringStyle(c)),
  ));
  const tooFew = { label: `Fewer than ${MIN_SERVED} served stops, or no households` };
  document.getElementById("nta-legend").replaceChildren(...legendItems(
    [...service.ntaClasses, tooFew],
    (c) => (c === tooFew
      ? { background: "transparent", border: "1.5px dashed var(--ink)" }
      : ringStyle(c)),
  ));
}

function ntaClass(share) {
  const classes = SERVICES[state.service].ntaClasses;
  let match = classes[0];
  for (const c of classes) if (share >= c.min) match = c;
  return match;
}

function circleStyle(nta) {
  const c = countsFor(nta);
  if (noHouseholds.has(nta) || c.served < MIN_SERVED) {
    return { radius: ntaCircleRadius(), color: getCss("--ink"), weight: 1.5, dashArray: "3 3", fillOpacity: 0, opacity: 1 };
  }
  const access = ntaClass(c.lacking[state.service] / c.served);
  return {
    radius: ntaCircleRadius(),
    color: access.ring,
    weight: isDarkest(access) ? 2 : 1.5,
    dashArray: null,
    fillColor: access.fill,
    fillOpacity: 1,
    opacity: 1,
  };
}

function boroughZoom() {
  return map.getZoom() < STOP_ZOOM;
}

// Zoom rule: at borough zoom, NTA circles replace stops, except in the selected NTA, whose
// stops always show (and whose circle is hidden). Layers are re-added circles first, then
// stops, so stops draw on top of any circle they touch.
function renderMapLayers() {
  if (!stopLayer) return;
  const borough = boroughZoom();
  circleLayer.clearLayers();
  stopLayer.clearLayers();
  if (borough) {
    for (const [nta, circle] of Object.entries(ntaCircles)) {
      if (nta === state.nta) continue;
      circle.setStyle(circleStyle(nta));
      circleLayer.addLayer(circle);
    }
  }
  for (const marker of stopMarkers) {
    if (borough && marker.feature.properties.nta2020 !== state.nta) continue;
    marker.setStyle(stopStyle(marker.feature));
    stopLayer.addLayer(marker);
  }

  // Legends follow what's drawn.
  const showStops = !borough || Boolean(state.nta);
  document.getElementById("nta-legend-block").hidden = !borough;
  document.getElementById("stop-legend-block").hidden = !showStops;
}

function render() {
  if (tractLayer) tractLayer.setStyle(tractStyle);
  if (ntaLayer) ntaLayer.setStyle(ntaStyle);
  renderMapLayers();
  updateFigures();
  updateLegend();
  fillAccessLegends();
  updateSummary();
}

function selectNta(nta) {
  picker.value = nta;
  picker.dispatchEvent(new Event("change"));
}

function ntaPopup(nta) {
  const c = countsFor(nta);
  const div = document.createElement("div");
  const name = document.createElement("strong");
  name.textContent = ntaNames[nta];
  const detail = document.createElement("div");
  detail.textContent = noHouseholds.has(nta)
    ? "No households live here, so no share is shown."
    : c.served < MIN_SERVED
    ? `Too few served stops to show a share: ${c.served} at ${SNAPSHOT_LABELS[state.snapshot]}.`
    : accessSentence(c);
  div.append(name, detail);
  return div;
}

function zoomToSelection() {
  map.invalidateSize();
  if (map.getSize().x === 0) {
    // Page opened in a hidden tab or pane: fit once it has a size.
    window.addEventListener("resize", zoomToSelection, { once: true });
    return;
  }
  const padding = panelPadding();
  if (!state.nta) {
    map.fitBounds(ntaLayer.getBounds(), padding);
    return;
  }
  ntaLayer.eachLayer((layer) => {
    if (layer.feature.properties.nta2020 === state.nta) {
      map.fitBounds(layer.getBounds(), { ...padding, maxZoom: 15 });
    }
  });
}

// Keep the fitted area clear of the panel: left of it on desktop, above it on phones.
function panelPadding() {
  const panel = document.getElementById("panel").getBoundingClientRect();
  const gap = 16;
  return window.matchMedia("(max-width: 600px)").matches
    ? { paddingTopLeft: [gap, gap], paddingBottomRight: [gap, panel.height + gap] }
    : { paddingTopLeft: [panel.right + gap, gap], paddingBottomRight: [gap, gap] };
}

function fillPicker(features) {
  const sorted = [...features].sort((a, b) => a.properties.ntaname.localeCompare(b.properties.ntaname));
  for (const f of sorted) {
    const { nta2020, ntaname, nta_type_label } = f.properties;
    ntaNames[nta2020] = ntaname;
    const option = document.createElement("option");
    option.value = nta2020;
    option.textContent = nta_type_label === "Residential" ? ntaname : `${ntaname} (${nta_type_label.toLowerCase()})`;
    picker.appendChild(option);
  }
}

async function loadJson(path) {
  const response = await fetch(DATA_VERSION ? `${path}?v=${DATA_VERSION}` : path);
  if (!response.ok) throw new Error(`${path}: HTTP ${response.status}`);
  return response.json();
}

async function init() {
  try {
    const [ntaData, tractData, stopData] = await Promise.all([
      loadJson("data/nta_queens.geojson"),
      loadJson("data/tracts_queens.geojson"),
      loadJson("data/stops_queens.geojson"),
    ]);

    // Drawn in order: tract shading under NTA outlines under stops.
    tractLayer = L.geoJSON(tractData, { style: tractStyle, interactive: false }).addTo(map);

    ntaFeatures = ntaData.features;
    for (const f of ntaFeatures) if (f.properties.households === 0) noHouseholds.add(f.properties.nta2020);
    ntaLayer = L.geoJSON(ntaData, {
      style: ntaStyle,
      onEachFeature: (feature, layer) => {
        layer.on("click", () => selectNta(feature.properties.nta2020));
      },
    }).addTo(map);

    stops = stopData.features;
    buildStopCounts();
    fillPicker(ntaData.features);

    // NTA circles at each NTA's interior point (from the build script). Clicking one selects
    // the NTA, like the picker, and shows its figure.
    circleLayer = L.layerGroup().addTo(map);
    for (const f of ntaFeatures) {
      const { nta2020, circle_lat, circle_lon } = f.properties;
      const latlng = [circle_lat, circle_lon];
      const circle = L.circleMarker(latlng, circleStyle(nta2020));
      circle.on("click", () => {
        selectNta(nta2020);
        map.openPopup(ntaPopup(nta2020), latlng, { maxWidth: 260, autoPan: false });
      });
      ntaCircles[nta2020] = circle;
    }

    // Stop markers are built once; renderMapLayers() decides which are drawn.
    stopLayer = L.layerGroup().addTo(map);
    L.geoJSON(stopData, {
      pointToLayer: (feature, latlng) => L.circleMarker(latlng, stopStyle(feature)),
      onEachFeature: (feature, layer) => {
        // maxWidth keeps the longer food popup inside a 375 px phone screen.
        layer.bindPopup(() => stopPopup(feature), { maxWidth: 260 });
        stopMarkers.push(layer);
      },
    });
    map.on("zoomend", renderMapLayers);

    zoomToSelection();
    render();
  } catch (err) {
    summary.textContent = "Map data didn't load. Run scripts/build_map_data.py, then reload.";
    console.error(err);
  }
}

function stopPopup(feature) {
  const p = feature.properties;
  const div = document.createElement("div");
  const name = document.createElement("strong");
  name.textContent = p.stop_name;
  const detail = document.createElement("div");
  detail.textContent = p[state.snapshot]
    ? `Scheduled local service at ${SNAPSHOT_LABELS[state.snapshot]}`
    : `No scheduled local service at ${SNAPSHOT_LABELS[state.snapshot]}`;
  div.append(name, detail);

  const service = SERVICES[state.service];
  for (const text of service.popupLines(p, state.snapshot)) {
    const line = document.createElement("div");
    line.className = "access-line";
    line.textContent = text;
    div.append(line);
  }
  if (p.network_flag) {
    const note = document.createElement("div");
    note.className = "access-note";
    note.textContent = service.flagNote;
    div.append(note);
  }
  return div;
}

picker.addEventListener("change", () => {
  state.nta = picker.value;
  render();
  zoomToSelection();
});

document.getElementById("service-picker").addEventListener("change", (event) => {
  state.service = event.target.value;
  map.closePopup();
  render();
});

document.querySelectorAll('input[name="snapshot"]').forEach((input) => {
  input.addEventListener("change", () => {
    state.snapshot = input.value;
    map.closePopup();
    render();
  });
});

document.querySelectorAll('input[name="measure"]').forEach((input) => {
  input.addEventListener("change", () => {
    state.measure = input.value;
    render();
  });
});

// Browsers can restore a form's last choice on reload; match the state to the control.
state.service = document.getElementById("service-picker").value;
updateLegend();
fillAccessLegends();
init();
