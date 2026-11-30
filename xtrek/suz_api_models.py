import json
from dataclasses import dataclass, asdict, field
from typing import List, Optional, Dict, Any

# --- Вспомогательный базовый класс ---
class SUZBase:
    def to_dict(self):
        def _clean_none(obj):
            if isinstance(obj, dict):
                return {k: _clean_none(v) for k, v in obj.items() if v is not None}
            elif isinstance(obj, list):
                return [_clean_none(v) for v in obj if v is not None]
            else:
                return obj

        # Исключаем None значения рекурсивно, чтобы JSON был чистым
        return _clean_none(asdict(self))
    
    def to_json(self):
        # Используем ensure_ascii=True, чтобы спецсимволы (ASCII 29) экранировались как \u001d
        return json.dumps(self.to_dict(), ensure_ascii=True, separators=(',', ':'))

# --- Блок Эмиссии (Заказ) ---

@dataclass
class OrderAttributes(SUZBase):
    productionOrderId: str
    createMethodType: str
    releaseMethodType: str
    paymentType: int
    contactPerson: str

@dataclass
class OrderProduct(SUZBase):
    gtin: str
    quantity: int
    serialNumberType: str
    templateId: int
    cisType: str
    attributes: Dict[str, Any] = field(default_factory=dict)

@dataclass
class EmissionOrder(SUZBase):
    productGroup: str
    attributes: OrderAttributes
    products: List[OrderProduct]

@dataclass
class EmissionOrderreceipts(SUZBase):
    orderId: str
    expectedCompleteTimestamp: int
    omsId: str
    productionOrderId: Optional[str] = None

# --- Блок получения кодов ---

@dataclass
class CodesBlock(SUZBase):
    codes: List[str]
    omsId: Optional[str] = None
    orderId: Optional[str] = None
    blockId: Optional[str] = None

# --- Блок Отчетов (Нанесение и Ввод в оборот) ---

@dataclass
class UtilisationReport(SUZBase):
    """Отчет о нанесении (Метод 4.4.11)"""
    sntins: List[str]
    attributes: Dict[str, Any] = field(default_factory=dict)
    productGroup: str = ""
    usageType: Optional[str] = None
    productionOrderId: Optional[str] = None

@dataclass
class UtilisationReportReceipt(SUZBase):
    """Ответ на отправку отчета о нанесении"""
    reportId: str
    productionOrderId: Optional[str] = None

@dataclass
class UtilisationReportStatus(SUZBase):
    """Статус обработки отчета о нанесении (Метод 4.4.13)"""
    omsId: str
    reportId: str
    reportStatus: str
    errorReason: Optional[str] = None
    productionOrderId: Optional[str] = None
    failureDetails: Optional[Dict[str, Any]] = field(default=None, repr=False)

@dataclass
class GtinDocument(SUZBase):
    certificate_date: str
    certificate_number: str
    certificate_type: str

@dataclass
class IntroduceProduct(SUZBase):
    uit_code: str
    tnved_code: str
    certificate_document_data: List[GtinDocument]

@dataclass
class IntroduceMessage(SUZBase):
    """Сообщение о вводе в оборот (True API)"""
    production_type: str = "OWN_PRODUCTION"
    production_date: str = ""
    owner_inn: str = ""
    producer_inn: str = ""
    participant_inn: str = ""
    products: List[IntroduceProduct] = field(default_factory=list)
    productionOrderId: Optional[str] = None

# --- Блок Агрегации ---

@dataclass
class AggregationUnit(SUZBase):
    sntins: List[str] = field(default_factory=list) # Для товаров
    aggregationType: Optional[str] = "AGGREGATION"
    unitSerialNumber: str = ""
    unitSerialNumberList: Optional[List[str]] = None # Для вложенных коробов
    unitSerialNumberType: Optional[str] = None

@dataclass
class AggregationReport(SUZBase):
    aggregationUnits: List[AggregationUnit]
    participantId: str
    productGroup: Optional[str] = None
    productionOrderId: Optional[str] = None

@dataclass
class DocumentWrapper(SUZBase):
    document_format: str
    product_document: str
    type: str
    signature: str

@dataclass
class DisaggregationProduct(SUZBase):
    """Aggregate referenced by a True API disaggregation document."""
    uitu: str

@dataclass
class DisaggregationMessage(SUZBase):
    """True API DISAGGREGATION_DOCUMENT body."""
    participant_inn: str
    products_list: List[DisaggregationProduct] = field(default_factory=list)

@dataclass
class ReaggregationItem(SUZBase):
    """One child removed from or added to an aggregate."""
    uit_uitu: Optional[str] = None
    kitu: Optional[str] = None

@dataclass
class ReaggregationMessage(SUZBase):
    """True API REAGGREGATION_DOCUMENT body."""
    participant_inn: str
    reaggregation_type: str
    uitu: str
    uit_uitu_list: List[ReaggregationItem] = field(default_factory=list)

@dataclass
class CisInformationChangeCodeGroup(SUZBase):
    """Группа кодов с одним видом и значением корректировки."""
    code: List[str] = field(default_factory=list)
    productionDate: Optional[str] = None
    expirationDate: Optional[str] = None

@dataclass
class CisInformationChangeMessage(SUZBase):
    """Документ True API CIS_INFORMATION_CHANGE."""
    participantInn: str
    codes: List[CisInformationChangeCodeGroup] = field(default_factory=list)

# --- Новые модели для работы со статусами и производственными заказами ---

@dataclass
class EquipmentAggBox(SUZBase):
    boxNumber: str
    productNumbersFull: Optional[List[str]] = field(default_factory=list)
    Number: Optional[int] = None
    boxTime: Optional[str] = None
    boxAgregate: Optional[bool] = None
    productNumbers: Optional[List[str]] = field(default_factory=list)

@dataclass
class EquipmentAggTaskReport(SUZBase):
    id: str
    readyBox: List[EquipmentAggBox]
    startTime: Optional[str] = None
    endTime: Optional[str] = None
    operator: Optional[str] = None
    operators: Optional[List[str]] = field(default_factory=list)
    model: Optional[str] = None
    build: Optional[str] = None
    sampleNumbers: Optional[List[str]] = field(default_factory=list)
    sampleNumbersFull: Optional[List[str]] = None
    defectiveCodes: Optional[List[str]] = None
    defectiveCodesFull: Optional[List[str]] = None
    emptyNumbers: Optional[List[str]] = None

@dataclass
class EquipmentAggTask(SUZBase):
    id: str
    gtin: str
    reportSchemaVersion: Optional[int] = None
    numBoxesInPallet: Optional[int] = None
    plannedPalletCount: Optional[int] = None
    palletSsccReserve: Optional[int] = None
    palletNumbers: List[str] = field(default_factory=list)
    date: Optional[str] = None
    lineNum: Optional[str] = None
    isGroup: Optional[bool] = None
    lotNo: Optional[str] = None
    expDate: Optional[str] = None
    addProdInfo: Optional[str] = None
    numPacksInBox: Optional[int] = None
    numРacksInBox: Optional[int] = None # Cyrillic 'P' as in user example
    numLayersInBox: Optional[int] = None
    maxNoRead: Optional[int] = None
    urlLabelProductTemplate: Optional[str] = None
    urlLabelBoxTemplate: Optional[str] = None
    numLabelAtBox: Optional[int] = None
    lengthBox: Optional[float] = None
    numPacksInParcel: Optional[int] = None
    boxLabelFields: List[Dict[str, Any]] = field(default_factory=list)
    productNumbers: List[str] = field(default_factory=list)
    boxNumbers: List[str] = field(default_factory=list)
    task_export_signed_link: Optional[str] = None

@dataclass
class PasportData(SUZBase):
    Format: str
    LabelLanguage: str
    Manufacturer_inn: str
    Manufacturer_name: str
    Manufacturer_address: str
    Manufacturer_phone: str
    Product_id: str
    Product_article: str
    Product_gtin: str
    Product_ShowArticle: str
    Product_name_part1: str
    Product_name_part2: str
    Product_name_part3: str
    Product_gost: str
    Product_PackInfo: str
    Product_PackQty: str
    Product_PackBarcode: str
    Product_PackIcons1: str
    Product_PackIcons2: str
    Product_ClientBarcode: str
    Batch_id: str
    Batch_number: str
    Batch_BN_1С: str
    Batch_BN_1С_full: str
    Batch_date_production: str
    Batch_date_packing: str
    Batch_date_expired: str
    Batch_date_packing_descr: str
    Batch_date_expired_descr: str
    client_AdditionalInfo: str
    alcoholVolume: Optional[str] = None

@dataclass
class ProductionOrder(SUZBase):
    Article: str
    Gtin: str
    Quantity: str
    PasportData: PasportData
    virtual: bool = False

@dataclass
class EmissionOrderStatus(SUZBase):
    omsId: str
    orderId: str
    gtin: str
    bufferStatus: str
    leftInBuffer: int
    totalCodes: int
    unavailableCodes: int
    availableCodes: int
    totalPassed: int
    poolsExhausted: bool
    templateId: Optional[int] = None
    expiredDate: Optional[str] = None
    productionOrderId: Optional[str] = None
