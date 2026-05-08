from datetime import datetime
from typing import List, Set

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, field_validator
from sqlalchemy import (
    create_engine,
    MetaData,
    Table,
    Column,
    Integer,
    String,
    Float,
    DateTime,
    select,
    insert,
    update,
    delete,
)

from config import (
    POSTGRES_HOST,
    POSTGRES_PORT,
    POSTGRES_USER,
    POSTGRES_PASSWORD,
    POSTGRES_DB,
)


DATABASE_URL = (
    f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

engine = create_engine(DATABASE_URL)
metadata = MetaData()

processed_agent_data = Table(
    "processed_agent_data",
    metadata,
    Column("id", Integer, primary_key=True, index=True),
    Column("road_state", String),
    Column("x", Float),
    Column("y", Float),
    Column("z", Float),
    Column("latitude", Float),
    Column("longitude", Float),
    Column("timestamp", DateTime),
)


class AccelerometerData(BaseModel):
    x: float
    y: float
    z: float


class GpsData(BaseModel):
    latitude: float
    longitude: float


class AgentData(BaseModel):
    accelerometer: AccelerometerData
    gps: GpsData
    timestamp: datetime

    @field_validator("timestamp", mode="before")
    @classmethod
    def check_timestamp(cls, value):
        if isinstance(value, datetime):
            return value
        try:
            return datetime.fromisoformat(value)
        except (TypeError, ValueError):
            raise ValueError("Invalid timestamp format. Expected ISO 8601 format.")


class ProcessedAgentData(BaseModel):
    road_state: str
    agent_data: AgentData


class ProcessedAgentDataInDB(BaseModel):
    id: int
    road_state: str
    x: float
    y: float
    z: float
    latitude: float
    longitude: float
    timestamp: datetime


app = FastAPI(title="Road Vision Store API")

subscriptions: Set[WebSocket] = set()


@app.websocket("/ws/")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    subscriptions.add(websocket)

    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        subscriptions.remove(websocket)


async def send_data_to_subscribers(data):
    for websocket in subscriptions:
        await websocket.send_json(data)


@app.post("/processed_agent_data/", response_model=List[ProcessedAgentDataInDB])
async def create_processed_agent_data(data: List[ProcessedAgentData]):
    created_items = []

    with engine.begin() as connection:
        for item in data:
            values = {
                "road_state": item.road_state,
                "x": item.agent_data.accelerometer.x,
                "y": item.agent_data.accelerometer.y,
                "z": item.agent_data.accelerometer.z,
                "latitude": item.agent_data.gps.latitude,
                "longitude": item.agent_data.gps.longitude,
                "timestamp": item.agent_data.timestamp,
            }

            query = (
                insert(processed_agent_data)
                .values(**values)
                .returning(processed_agent_data)
            )

            result = connection.execute(query).mappings().first()
            created_items.append(dict(result))

    await send_data_to_subscribers(created_items)

    return created_items


@app.get(
    "/processed_agent_data/{processed_agent_data_id}",
    response_model=ProcessedAgentDataInDB,
)
def read_processed_agent_data(processed_agent_data_id: int):
    with engine.connect() as connection:
        query = select(processed_agent_data).where(
            processed_agent_data.c.id == processed_agent_data_id
        )
        result = connection.execute(query).mappings().first()

    if result is None:
        raise HTTPException(status_code=404, detail="ProcessedAgentData not found")

    return dict(result)


@app.get(
    "/processed_agent_data/",
    response_model=List[ProcessedAgentDataInDB],
)
def list_processed_agent_data():
    with engine.connect() as connection:
        query = select(processed_agent_data).order_by(processed_agent_data.c.id)
        result = connection.execute(query).mappings().all()

    return [dict(row) for row in result]


@app.put(
    "/processed_agent_data/{processed_agent_data_id}",
    response_model=ProcessedAgentDataInDB,
)
def update_processed_agent_data(
    processed_agent_data_id: int,
    data: ProcessedAgentData,
):
    values = {
        "road_state": data.road_state,
        "x": data.agent_data.accelerometer.x,
        "y": data.agent_data.accelerometer.y,
        "z": data.agent_data.accelerometer.z,
        "latitude": data.agent_data.gps.latitude,
        "longitude": data.agent_data.gps.longitude,
        "timestamp": data.agent_data.timestamp,
    }

    with engine.begin() as connection:
        query = (
            update(processed_agent_data)
            .where(processed_agent_data.c.id == processed_agent_data_id)
            .values(**values)
            .returning(processed_agent_data)
        )

        result = connection.execute(query).mappings().first()

    if result is None:
        raise HTTPException(status_code=404, detail="ProcessedAgentData not found")

    return dict(result)


@app.delete(
    "/processed_agent_data/{processed_agent_data_id}",
    response_model=ProcessedAgentDataInDB,
)
def delete_processed_agent_data(processed_agent_data_id: int):
    with engine.begin() as connection:
        query = (
            delete(processed_agent_data)
            .where(processed_agent_data.c.id == processed_agent_data_id)
            .returning(processed_agent_data)
        )

        result = connection.execute(query).mappings().first()

    if result is None:
        raise HTTPException(status_code=404, detail="ProcessedAgentData not found")

    return dict(result)


@app.get("/")
def root():
    return {"message": "Road Vision Store API is running"}
