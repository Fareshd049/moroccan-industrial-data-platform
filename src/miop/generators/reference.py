"""Static reference data: Moroccan sites, regions, calendar and vehicle catalog.

Coordinates are real (city / industrial-zone level). The company itself and all
people are fictional.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class Site:
    location_id: str
    name: str
    city: str
    region: str
    site_type: str  # depot | plant | mine | port | office
    latitude: float
    longitude: float


SITES: tuple[Site, ...] = (
    Site("LOC001", "Casablanca Logistics Hub", "Casablanca", "Casablanca-Settat", "depot", 33.5731, -7.5898),
    Site("LOC002", "Jorf Lasfar Industrial Platform", "El Jadida", "Casablanca-Settat", "plant", 33.1050, -8.6380),
    Site("LOC003", "Khouribga Phosphate Mine", "Khouribga", "Beni Mellal-Khenifra", "mine", 32.8811, -6.9063),
    Site("LOC004", "Benguerir Mine", "Benguerir", "Marrakech-Safi", "mine", 32.2360, -7.9540),
    Site("LOC005", "Safi Industrial Port", "Safi", "Marrakech-Safi", "port", 32.2994, -9.2372),
    Site("LOC006", "Tanger Med Logistics Zone", "Tanger", "Tanger-Tetouan-Al Hoceima", "port", 35.8890, -5.4980),
    Site("LOC007", "Kenitra Atlantic Free Zone", "Kenitra", "Rabat-Sale-Kenitra", "plant", 34.2610, -6.5802),
    Site("LOC008", "Marrakech Regional Depot", "Marrakech", "Marrakech-Safi", "depot", 31.6295, -7.9811),
    Site("LOC009", "Agadir Regional Depot", "Agadir", "Souss-Massa", "depot", 30.4278, -9.5981),
    Site("LOC010", "Fes Regional Depot", "Fes", "Fes-Meknes", "depot", 34.0181, -5.0078),
    Site("LOC011", "Oujda Regional Depot", "Oujda", "Oriental", "depot", 34.6814, -1.9086),
    Site("LOC012", "Laayoune Phosphate Site", "Laayoune", "Laayoune-Sakia El Hamra", "mine", 27.1253, -13.1625),
    Site("LOC013", "Rabat Headquarters", "Rabat", "Rabat-Sale-Kenitra", "office", 34.0209, -6.8416),
    Site("LOC014", "Meknes Regional Depot", "Meknes", "Fes-Meknes", "depot", 33.8935, -5.5473),
)
SITE_BY_ID = {s.location_id: s for s in SITES}

# Morocco bounding box (incl. southern provinces) used by GPS validation too.
MOROCCO_BBOX = {"lat_min": 20.7, "lat_max": 36.0, "lon_min": -17.2, "lon_max": -0.9}

# Fuel prices are lower in the southern provinces (tax exemptions).
REGIONAL_PRICE_FACTOR = {"Laayoune-Sakia El Hamra": 0.82}

# Road distance ~= great-circle distance x detour factor (Moroccan network).
ROAD_DETOUR_FACTOR = 1.22


@dataclass(frozen=True)
class Department:
    department_id: str
    name: str
    cost_center: str
    home_sites: tuple[str, ...]
    # vehicle_type -> share of the department fleet
    fleet_mix: dict[str, float]
    # candidate destinations for road trips
    destinations: tuple[str, ...]


DEPARTMENTS: tuple[Department, ...] = (
    Department(
        "DEP01",
        "Mining Haulage",
        "CC-1100",
        ("LOC003", "LOC004", "LOC012"),
        {
            "tipper_truck": 0.40,
            "excavator": 0.15,
            "wheel_loader": 0.15,
            "bulldozer": 0.08,
            "pickup": 0.12,
            "heavy_truck": 0.10,
        },
        ("LOC002", "LOC005", "LOC003", "LOC004"),
    ),
    Department(
        "DEP02",
        "Port Logistics",
        "CC-1200",
        ("LOC002", "LOC005", "LOC006"),
        {"heavy_truck": 0.50, "wheel_loader": 0.15, "light_truck": 0.20, "pickup": 0.15},
        ("LOC001", "LOC002", "LOC003", "LOC004", "LOC005", "LOC006", "LOC007"),
    ),
    Department(
        "DEP03",
        "Distribution",
        "CC-1300",
        ("LOC001", "LOC008", "LOC009", "LOC010", "LOC011", "LOC014", "LOC007"),
        {"heavy_truck": 0.30, "light_truck": 0.40, "van": 0.30},
        ("LOC001", "LOC007", "LOC008", "LOC009", "LOC010", "LOC011", "LOC013", "LOC014"),
    ),
    Department(
        "DEP04",
        "Construction & Earthworks",
        "CC-1400",
        ("LOC002", "LOC007", "LOC001"),
        {"excavator": 0.25, "tipper_truck": 0.35, "bulldozer": 0.10, "pickup": 0.20, "wheel_loader": 0.10},
        ("LOC001", "LOC002", "LOC007", "LOC013"),
    ),
    Department(
        "DEP05",
        "Maintenance Services",
        "CC-1500",
        ("LOC001", "LOC003", "LOC006"),
        {"van": 0.60, "pickup": 0.40},
        ("LOC001", "LOC002", "LOC003", "LOC004", "LOC005", "LOC006", "LOC007", "LOC013"),
    ),
    Department(
        "DEP06",
        "Administration & Management",
        "CC-1600",
        ("LOC013", "LOC001"),
        {"car": 0.75, "bus": 0.25},
        ("LOC001", "LOC007", "LOC013"),
    ),
)
DEPARTMENT_SHARE = {"DEP01": 0.26, "DEP02": 0.22, "DEP03": 0.24, "DEP04": 0.14, "DEP05": 0.07, "DEP06": 0.07}


@dataclass(frozen=True)
class VehicleProfile:
    vehicle_type: str
    category: str  # road | equipment
    license_class: str
    makes_models: tuple[tuple[str, str], ...]
    tank_l: tuple[int, int]
    # road: L/100km ; equipment: L/hour
    consumption: tuple[float, float]
    # road: km/day ; equipment: engine hours/day
    daily_usage: tuple[float, float]
    fuel_types: tuple[str, ...]
    price_mad: tuple[int, int]
    max_payload_t: float
    service_interval: int  # km (road) or engine hours (equipment)


VEHICLE_PROFILES: dict[str, VehicleProfile] = {
    p.vehicle_type: p
    for p in (
        VehicleProfile(
            "heavy_truck",
            "road",
            "CE",
            (
                ("Volvo", "FH 460"),
                ("Mercedes-Benz", "Actros 1845"),
                ("Renault Trucks", "T 480"),
                ("MAN", "TGX 18.470"),
                ("Scania", "R 450"),
            ),
            (400, 600),
            (29.0, 36.0),
            (260, 520),
            ("diesel",),
            (1_100_000, 1_600_000),
            26.0,
            30_000,
        ),
        VehicleProfile(
            "tipper_truck",
            "road",
            "C",
            (
                ("Volvo", "FMX 440"),
                ("Mercedes-Benz", "Arocs 3345"),
                ("Renault Trucks", "K 440"),
                ("Iveco", "Trakker 410"),
            ),
            (300, 400),
            (36.0, 46.0),
            (120, 260),
            ("diesel",),
            (950_000, 1_400_000),
            30.0,
            20_000,
        ),
        VehicleProfile(
            "light_truck",
            "road",
            "C",
            (("Isuzu", "NPR 75"), ("Mitsubishi Fuso", "Canter 7C15"), ("Iveco", "Daily 70C")),
            (100, 140),
            (14.0, 18.5),
            (150, 340),
            ("diesel",),
            (380_000, 520_000),
            4.5,
            20_000,
        ),
        VehicleProfile(
            "van",
            "road",
            "B",
            (("Renault", "Master"), ("Ford", "Transit"), ("Fiat", "Ducato"), ("Peugeot", "Boxer")),
            (80, 90),
            (8.8, 11.2),
            (90, 260),
            ("diesel",),
            (260_000, 360_000),
            1.4,
            15_000,
        ),
        VehicleProfile(
            "pickup",
            "road",
            "B",
            (("Toyota", "Hilux"), ("Isuzu", "D-Max"), ("Mitsubishi", "L200"), ("Nissan", "Navara")),
            (75, 80),
            (9.0, 12.0),
            (70, 240),
            ("diesel",),
            (280_000, 420_000),
            1.0,
            15_000,
        ),
        VehicleProfile(
            "car",
            "road",
            "B",
            (("Dacia", "Logan"), ("Dacia", "Duster"), ("Renault", "Clio"), ("Hyundai", "Accent")),
            (45, 55),
            (5.4, 7.6),
            (40, 160),
            ("diesel", "gasoline"),
            (150_000, 260_000),
            0.4,
            15_000,
        ),
        VehicleProfile(
            "bus",
            "road",
            "D",
            (("Mercedes-Benz", "Tourismo"), ("Irizar", "i4"), ("Iveco", "Crossway")),
            (250, 300),
            (24.0, 31.0),
            (110, 230),
            ("diesel",),
            (1_200_000, 1_900_000),
            4.0,
            25_000,
        ),
        VehicleProfile(
            "excavator",
            "equipment",
            "ENGIN",
            (("Caterpillar", "336"), ("Komatsu", "PC360"), ("Volvo CE", "EC380")),
            (550, 650),
            (17.0, 27.0),
            (5.5, 10.0),
            ("diesel",),
            (2_300_000, 3_400_000),
            0.0,
            500,
        ),
        VehicleProfile(
            "wheel_loader",
            "equipment",
            "ENGIN",
            (("Caterpillar", "966"), ("Komatsu", "WA470"), ("Volvo CE", "L150H")),
            (330, 420),
            (13.0, 21.0),
            (5.0, 9.5),
            ("diesel",),
            (1_900_000, 2_700_000),
            0.0,
            500,
        ),
        VehicleProfile(
            "bulldozer",
            "equipment",
            "ENGIN",
            (("Caterpillar", "D8T"), ("Komatsu", "D155AX")),
            (600, 700),
            (28.0, 40.0),
            (5.0, 9.0),
            ("diesel",),
            (3_500_000, 4_800_000),
            0.0,
            500,
        ),
    )
}

CARGO_BY_DEPARTMENT = {
    "DEP01": ("phosphate_rock", "overburden", "phosphate_rock"),
    "DEP02": ("containers", "sulfur", "phosphate_fertilizer", "ammonia_equipment"),
    "DEP03": ("general_goods", "spare_parts", "consumables", "construction_materials"),
    "DEP04": ("construction_materials", "aggregates", "earth"),
    "DEP05": ("tools_and_parts",),
    "DEP06": ("personnel",),
}

FIRST_NAMES = (
    "Mohamed",
    "Ahmed",
    "Youssef",
    "Hamza",
    "Omar",
    "Karim",
    "Rachid",
    "Said",
    "Abdellah",
    "Hassan",
    "Mustapha",
    "Khalid",
    "Hicham",
    "Nabil",
    "Driss",
    "Brahim",
    "Aziz",
    "Jamal",
    "Anas",
    "Ayoub",
    "Imane",
    "Fatima Zahra",
    "Khadija",
    "Salma",
    "Sara",
    "Nadia",
    "Meryem",
    "Hajar",
    "Zineb",
    "Laila",
    "Mehdi",
    "Soufiane",
    "Adil",
    "Tarik",
    "Yassine",
    "Reda",
    "Ilyas",
    "Othmane",
    "Abderrahim",
    "Lahcen",
)
LAST_NAMES = (
    "El Amrani",
    "Benali",
    "Alaoui",
    "El Idrissi",
    "Bennani",
    "Tazi",
    "Berrada",
    "Chraibi",
    "El Fassi",
    "Ouazzani",
    "Lahlou",
    "Benjelloun",
    "Haddad",
    "Ziani",
    "Mansouri",
    "Bouzid",
    "El Khatib",
    "Naciri",
    "Saidi",
    "Rami",
    "Kettani",
    "Belhaj",
    "Jebli",
    "Ait Taleb",
    "Ait Ouahmane",
    "Oubella",
    "Boukhari",
    "El Ouardi",
    "Lamrani",
    "Sbai",
    "Harrak",
    "Fikri",
    "Moutawakil",
    "Zouhair",
    "Bakkali",
    "Azzouzi",
)
TECHNICIANS = ("T-101", "T-102", "T-103", "T-104", "T-105", "T-106", "T-107", "T-108", "T-109", "T-110")

# Moroccan public holidays in the simulated window (Islamic holidays approximated).
PUBLIC_HOLIDAYS: frozenset[date] = frozenset(
    {
        date(2026, 1, 1),
        date(2026, 1, 11),
        date(2026, 1, 14),
        date(2026, 3, 20),
        date(2026, 3, 21),  # Eid al-Fitr (approx.)
        date(2026, 5, 1),
        date(2026, 5, 27),
        date(2026, 5, 28),  # Eid al-Adha (approx.)
        date(2026, 6, 16),  # Islamic New Year (approx.)
        date(2026, 7, 30),
        date(2026, 8, 14),
        date(2026, 8, 20),
        date(2026, 8, 21),
        date(2026, 8, 25),  # Mawlid (approx.)
        date(2026, 11, 6),
        date(2026, 11, 18),
    }
)
# Ramadan 1447 (approx.): shorter working days.
RAMADAN = (date(2026, 2, 18), date(2026, 3, 19))

# Climate profile per city: (mean annual max temp C, seasonal amplitude C, annual rain mm, wind km/h)
CITY_CLIMATE = {
    "Casablanca": (22.0, 5.0, 420, 18),
    "El Jadida": (22.0, 4.5, 350, 20),
    "Khouribga": (24.5, 9.0, 330, 14),
    "Benguerir": (26.5, 9.5, 250, 15),
    "Safi": (23.0, 4.5, 340, 22),
    "Tanger": (21.5, 5.5, 700, 24),
    "Kenitra": (22.5, 5.5, 560, 17),
    "Marrakech": (27.0, 9.5, 250, 12),
    "Agadir": (24.5, 4.0, 220, 16),
    "Fes": (24.5, 10.0, 520, 12),
    "Oujda": (24.0, 9.5, 340, 15),
    "Laayoune": (26.0, 4.0, 50, 26),
    "Rabat": (22.5, 5.0, 520, 17),
    "Meknes": (24.0, 9.5, 540, 13),
}
