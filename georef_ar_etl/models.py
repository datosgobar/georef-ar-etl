"""Módulo 'models' de georef-ar-etl.

Define los modelos utilizados durante el proceso de ETL, que representan
distintas entidades geográficas.

"""

# pylint: disable=no-self-argument
import json
from shapely import wkt, geometry as shg
from sqlalchemy import Column, String, Float, Integer, ForeignKey
from sqlalchemy.orm import validates, relationship
from sqlalchemy.ext.declarative import declarative_base, declared_attr
from geoalchemy2 import Geometry
from .exceptions import ValidationException
from . import constants

SRID = 4326
"""int: Código SRID del sistema de coordenadas WGS84.
"""

Base = declarative_base()


def get_relationship(model_name, cascade='all, delete', passive_deletes=True,
                     **kwargs):
    """Helper para facilitar la creación de relaciones entre tablas de
    SQLAlchemy. Las relaciones permiten acceder a entidades que hagan
    referencia a otras mediante una Foreign Key. Por ejemplo, se puede
    tomar un objeto Province y acceder a su propiedad 'localidades' para
    obtener automáticamente todas las localidades de esa provincia.

    Args:
        model_name (str): Nombre del modelo al cual relacionar.
        cascade (str): Parámetros para CASCADE de SQL.
        passive_deletes (bool): No cargar modelos cuando se elimina el objeto
            al que referencian.
        kwargs: Parámetros extra para relationship().

    Returns:
        sqlalchemy.orm.relationships.RelationshipProperty: Relación.

    """
    return relationship(model_name, cascade=cascade,
                        passive_deletes=passive_deletes,
                        **kwargs)


class EntityMixin:
    """Modelo base para todos los modelos utilizados en el ETL.

    Attributes:
        _id_len (int): Longitud que deberían tener los IDs utilizados por esta
            entidad. Los IDs en sí son de tipo 'str'.
        id (str): ID de la entidad.
        nombre (str): Nombre de la entidad.
        fuente (str): Fuente de datos de la entidad.
        categoria (str): Categoría de la entidad. La definición de categoría
            varía de acuerdo a cada tipo de entidad geográfica.

    """

    _id_len = None

    id = Column(String, primary_key=True)
    nombre = Column(String, nullable=False)
    fuente = Column(String, nullable=False)
    categoria = Column(String, nullable=False)

    @validates('id')
    def validate_id(self, _key, value):
        """Valida la longitud del valor a utilizar como ID de la entidad.

        Args:
            _key (str): Campo de ID ('id').
            value (str): Valor a establecer como ID.

        Returns:
            str: Valor del campo validado.

        """
        valid_lengths = [self._id_len] if isinstance(self._id_len, int) else self._id_len

        if len(value) not in valid_lengths:
            raise ValidationException(
                'La longitud del ID debe ser {}.'.format(self._id_len))

        return value

    @validates('nombre')
    def validate_name(self, _key, name):
        """Valida el valor a utilizar como nombre de la entidad.

        Args:
            _key (str): Campo de nombre ('nombre').
            value (str): Valor a establecer como nombre.

        Returns:
            str: Valor del campo validado.

        """
        if not name:
            raise ValidationException('El nombre no puede ser vacío.')

        return name

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        raise NotImplementedError()


class NamelessEntityMixin:
    """Modelo base para los modelos utilizados en el ETL que no poseen nombres ni categoría.

    Attributes:
        _id_len (int): Longitud que deberían tener los IDs utilizados por esta
            entidad. Los IDs en sí son de tipo 'str'.
        id (str): ID de la entidad.
        fuente (str): Fuente de datos de la entidad.

    """

    _id_len = None

    id = Column(String, primary_key=True)
    fuente = Column(String, nullable=False)

    @validates('id')
    def validate_id(self, _key, value):
        """Valida la longitud del valor a utilizar como ID de la entidad.

        Args:
            _key (str): Campo de ID ('id').
            value (str): Valor a establecer como ID.

        Returns:
            str: Valor del campo validado.

        """
        if len(value) != self._id_len:
            raise ValidationException(
                'La longitud del ID debe ser {}.'.format(self._id_len))

        return value

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        raise NotImplementedError()


class InProvinceMixin:
    """Define atributos y funciones de entidades que están contenidas dentro de
    una provincia, o pertenecen a una.

    Attributes:
        provincia_id (str): ID de la provincia referenciada.

    """

    @declared_attr
    def provincia_id(cls):
        return Column(
            String, ForeignKey(constants.PROVINCES_ETL_TABLE + '.id',
                               ondelete='cascade'),
            nullable=False
        )

    def provincia_nombre(self, session):
        """Retorna el nombre de la provincia a la cual pertenece la entidad.
        El nombre de método está en castellano para mantener consistencia con
        los demás campos de los modelos.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            str: Nombre de la provincia.

        """
        return session.query(Province).get(self.provincia_id).nombre


class InNullableDepartmentMixin:
    """Define atributos y funciones de entidades que están opcionalmente
    contenidas dentro de un departamento, o pertenecen a uno (o no).

    Attributes:
        departamento_id (str): ID del departamento referenciado, o 'None'.

    """

    @declared_attr
    def departamento_id(cls):
        return Column(
            String,
            ForeignKey(constants.DEPARTMENTS_ETL_TABLE + '.id',
                       ondelete='cascade')
        )

    @validates('departamento_id')
    def validate_department_id(self, _key, value):
        """Valida el valor a utilizar como ID de departamento.

        Args:
            _key (str): Campo de nombre ('departamento_id').
            value (str): Valor a establecer como ID.

        Returns:
            str: Valor del campo validado.

        """
        # Si se epecificó el departamento 02000, almacenar NULL (ver comentario
        # en constants.py).
        return value if value != constants.CABA_VIRTUAL_DEPARTMENT_ID else None

    def departamento_nombre(self, session):
        """Retorna el nombre del departamento a la cual pertenece la entidad.
        El nombre de método está en castellano para mantener consistencia con
        los demás campos de los modelos.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            str: Nombre del departamento.

        """
        if not self.departamento_id:
            return None

        return session.query(Department).get(self.departamento_id).nombre


class InDepartmentMixin:
    """Define atributos y funciones de entidades que están contenidas dentro de
    un departamento, o pertenecen a uno.

    Attributes:
        departamento_id (str): ID del departamento referenciado.

    """

    @declared_attr
    def departamento_id(cls):
        return Column(
            String,
            ForeignKey(constants.DEPARTMENTS_ETL_TABLE + '.id',
                       ondelete='cascade'),
            nullable=False
        )

    def departamento_nombre(self, session):
        """Retorna el nombre del departamento a la cual pertenece la entidad.
        El nombre de método está en castellano para mantener consistencia con
        los demás campos de los modelos.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            str: Nombre del departamento.

        """
        return session.query(Department).get(self.departamento_id).nombre


class InNullableLocalGovernmentMixin:
    """Define atributos y funciones de entidades que están opcionalmente
    contenidas dentro de un gobierno local, o pertenecen a uno (o no).

    Attributes:
        gobierno_local_id (str): ID del gobierno local referenciado, o 'None'.

    """

    @declared_attr
    def gobierno_local_id(cls):
        return Column(
            String,
            ForeignKey(constants.LOCAL_GOVERNMENTS_ETL_TABLE + '.id',
                       ondelete='cascade'),
            nullable=True
        )

    def gobierno_local_nombre(self, session):
        """Retorna el nombre del gobierno locals al cual pertenece la entidad. El
        nombre de método está en castellano para mantener consistencia con los
        demás campos de los modelos.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            str: Nombre del gobierno local.

        """
        if not self.gobierno_local_id:
            return None

        return session.query(LocalGovernment).get(self.gobierno_local_id).nombre

class InSettlementMixin:
    """Define atributos y funciones de entidades que están contenidas dentro de
    un asentamiento, o pertenecen a uno.

    Attributes:
        departamento_id (str): ID del asentamiento referenciado.

    """

    @declared_attr
    def asentamiento_id(cls):
        return Column(
            String,
            ForeignKey(constants.SETTLEMENTS_ETL_TABLE + '.id',
                       ondelete='cascade'),
            nullable=False
        )

    def asentamiento_nombre(self, session):
        """Retorna el nombre del asentamiento al cual pertenece la entidad.
        El nombre de método está en castellano para mantener consistencia con
        los demás campos de los modelos.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            str: Nombre del asentamiento.

        """
        return session.query(Settlement).get(self.asentamiento_id).nombre

class InCensusLocalityMixin:
    """Define atributos y funciones de entidades que pertececen a una localidad
    censal.

    Attributes:
        localidad_censal_id (str): ID de la localidad referenciada.

    """

    @declared_attr
    def localidad_censal_id(cls):
        return Column(
            String,
            ForeignKey(constants.CENSUS_LOCALITIES_ETL_TABLE + '.id',
                       ondelete='cascade'),
            # Facilitar la migración de la DB haciendo que el campo sea
            # nullable en la base.
            nullable=True
        )

    @validates('localidad_censal_id')
    def validate_census_locality_id(self, _key, value):
        """Valida el valor a utilizar como ID de localidad censal.

        Args:
            _key (str): Campo de nombre ('localidad_censal_id').
            value (str): Valor a establecer como ID.

        Returns:
            str: Valor del campo validado.

        """
        if not value:
            raise ValidationException('La localidad censal no puede ser nula.')

        return value

    def localidad_censal_nombre(self, session):
        """Retorna el nombre de la localidad censal a la cual pertenece la
        entidad. El nombre de método está en castellano para mantener
        consistencia con los demás campos de los modelos.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            str: Nombre de la localidad censal.

        """
        return session.query(CensusLocality).get(
            self.localidad_censal_id).nombre


class InNullableAgglomerationsMixin:
    """Define atributos y funciones de entidades que están opcionalmente
    contenidas dentro de un aglomerado, o pertenecen a uno (o no).

    Attributes:
        aglomerado_id (str): ID del aglomerado referenciado, o 'None'.

    """

    @declared_attr
    def aglomerado_id(cls):
        return Column(
            String,
            ForeignKey(constants.AGGLOMERATIONS_ETL_TABLE + '.id',
                       ondelete='cascade')
        )

    @validates('aglomerado_id')
    def validate_aglomerado_id(self, _key, value):
        """Valida el valor a utilizar como ID de departamento.

        Args:
            _key (str): Campo de nombre ('aglomerado_id').
            value (str): Valor a establecer como ID.

        Returns:
            str: Valor del campo validado.

        """
        # Si se epecificó el departamento 02000, almacenar NULL (ver comentario
        # en constants.py).
        return value if value != constants.CABA_VIRTUAL_DEPARTMENT_ID else None

    def aglomerado_nombre(self, session):
        """Retorna el nombre del aglomerado al cual pertenece la entidad.
        El nombre de método está en castellano para mantener consistencia con
        los demás campos de los modelos.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            str: Nombre del aglomerado.

        """
        if not self.aglomerado_id:
            return None

        return session.query(Agglomerations).get(self.aglomerado_id).nombre


class InCensusTractsMixin:
    """Define atributos y funciones de entidades que están contenidas dentro de
    una fracción censal, o pertenecen a uno.

    Attributes:
        fraccion_censal_id (str): ID de la fracción censal referenciada.

    """

    @declared_attr
    def fraccion_censal_id(cls):
        return Column(
            String,
            ForeignKey(constants.CENSUS_TRACTS_ETL_TABLE + '.id',
                       ondelete='cascade'),
            nullable=False
        )

    def fraccion_censal_nombre(self, session):
        """Retorna el nombre de la fracción censal a la cual pertenece la entidad.
        El nombre de método está en castellano para mantener consistencia con
        los demás campos de los modelos.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            str: Nombre de la fracción censal.

        """
        return session.query(CensusTracts).get(self.fraccion_censal_id).nombre


class InNullableCensusLocalityMixin:
    """Define atributos y funciones de entidades que pertececen opcionalmente a
    una localida censal.

    Attributes:
        localidad_censal_id (str): ID de la localidad referenciada, o 'None'.

    """

    @declared_attr
    def localidad_censal_id(cls):
        return Column(
            String,
            ForeignKey(constants.CENSUS_LOCALITIES_ETL_TABLE + '.id',
                       ondelete='cascade'),
            nullable=True
        )

    def localidad_censal_nombre(self, session):
        """Retorna el nombre de la localidad censal a la cual pertenece la
        entidad. El nombre de método está en castellano para mantener
        consistencia con los demás campos de los modelos.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            str: Nombre de la localidad censal.

        """
        if not self.localidad_censal_id:
            return None

        return session.query(CensusLocality).get(
            self.localidad_censal_id).nombre


class InNullableLocalityMixin:
    """Define atributos y funciones de entidades que pertececen opcionalmente a
    una localidad.

    Attributes:
        localidad_id (str): ID de la localidad referenciada, o 'None'.

    """

    @declared_attr
    def localidad_id(cls):
        return Column(
            String,
            ForeignKey(constants.LOCALITIES_ETL_TABLE + '.id',
                       ondelete='cascade'),
            nullable=True
        )

    def localidad_nombre(self, session):
        """Retorna el nombre de la localidad a la cual pertenece la
        entidad. El nombre de método está en castellano para mantener
        consistencia con los demás campos de los modelos.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            str: Nombre de la localidad.

        """
        if not self.localidad_id:
            return None

        return session.query(Locality).get(
            self.localidad_id).nombre


class Province(Base, EntityMixin):
    """Modelo utilizado para representar provincias.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        _id_len (int): Longitud de los IDs.
        nombre_completo (str): Nombre completo de la provincia, es decir, la
            categoría de la provincia junto a su nombre: 'Provincia de Jujuy'.
        iso_id (str): Código ISO 3166-2 de la provincia.
        iso_nombre (str): Nombre ISO 3166-2 de la provincia.
        lon (float): Longitud del centroide de la provincia.
        lat (float): Latitud del centroide de la provincia.
        geometría (geoalchemy2.Geometry): Geometría de la provincia.

    """

    __tablename__ = constants.PROVINCES_ETL_TABLE
    _id_len = constants.PROVINCE_ID_LEN

    nombre_completo = Column(String, nullable=False)
    iso_id = Column(String, nullable=False)
    iso_nombre = Column(String, nullable=False)
    lon = Column(Float, nullable=False)
    lat = Column(Float, nullable=False)
    geometria = Column(Geometry('MULTIPOLYGON', srid=SRID), nullable=False)

    departamentos = get_relationship('Department')
    local_governments = get_relationship('LocalGovernment')
    localidades_censales = get_relationship('CensusLocality')
    asentamientos = get_relationship('Settlement')
    localidades = get_relationship('Locality')
    calles = get_relationship('Street')

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        return {
            'id': self.id,
            'nombre': self.nombre,
            'nombre_completo': self.nombre_completo,
            'fuente': self.fuente,
            'categoria': self.categoria,
            'centroide': {
                'lon': self.lon,
                'lat': self.lat
            },
            'iso_id': self.iso_id,
            'iso_nombre': self.iso_nombre,
            'geometria': json.loads(session.scalar(
                self.geometria.ST_AsGeoJSON()))
        }


class Department(Base, EntityMixin, InProvinceMixin):
    """Modelo utilizado para representar departamentos.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        _id_len (int): Longitud de los IDs.
        nombre_completo (str): Nombre completo del departamento, es decir, la
            categoría del departamento junto a su nombre: 'Partido de San
            Antonio de Areco'.
        provincia_interseccion (float): Porcentaje del área de la provincia que
            ocupa el departamento (entre 0 y 1).
        lon (float): Longitud del centroide del departamento.
        lat (float): Latitud del centroide del departamento.
        geometría (geoalchemy2.Geometry): Geometría del departamento.

    """

    __tablename__ = constants.DEPARTMENTS_ETL_TABLE
    _id_len = constants.DEPARTMENT_ID_LEN

    nombre_completo = Column(String, nullable=False)
    provincia_interseccion = Column(Float, nullable=False)
    lon = Column(Float, nullable=False)
    lat = Column(Float, nullable=False)
    geometria = Column(Geometry('MULTIPOLYGON', srid=SRID), nullable=False)

    localidades_censales = get_relationship('CensusLocality')
    asentamientos = get_relationship('Settlement')
    localidades = get_relationship('Locality')
    calles = get_relationship('Street')

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        return {
            'id': self.id,
            'nombre': self.nombre,
            'nombre_completo': self.nombre_completo,
            'provincia': {
                'id': self.provincia_id,
                'nombre': self.provincia_nombre(session),
                'interseccion': self.provincia_interseccion,
            },
            'fuente': self.fuente,
            'categoria': self.categoria,
            'centroide': {
                'lon': self.lon,
                'lat': self.lat
            },
            'geometria': json.loads(session.scalar(
                self.geometria.ST_AsGeoJSON()))
        }


class LocalGovernment(Base, EntityMixin, InProvinceMixin):
    """Modelo utilizado para representar gobiernos locales.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        _id_len (int): Longitud de los IDs.
        nombre_completo (str): Nombre completo del gobierno local, es decir, la
            categoría del gobierno local junto a su nombre: 'Comuna Salto Grande'.
        provincia_interseccion (float): Porcentaje del área de la provincia que
            ocupa el gobierno local (entre 0 y 1).
        lon (float): Longitud del centro del gobierno local.
        lat (float): Latitud del centro del gobierno local.
        geometría (geoalchemy2.Geometry): Geometría del gobierno local (Punto o polígono).

    """

    __tablename__ = constants.LOCAL_GOVERNMENTS_ETL_TABLE
    _id_len = constants.LOCAL_GOVERNMENT_ID_LEN

    nombre_completo = Column(String, nullable=False)
    provincia_interseccion = Column(Float, nullable=False)
    lon = Column(Float, nullable=False)
    lat = Column(Float, nullable=False)
    geometria = Column(Geometry('MULTIPOLYGON', srid=SRID), nullable=False)

    localidades_censales = get_relationship('CensusLocality')
    asentamientos = get_relationship('Settlement')
    localidades = get_relationship('Locality')

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        return {
            'id': self.id,
            'nombre': self.nombre,
            'nombre_completo': self.nombre_completo,
            'provincia': {
                'id': self.provincia_id,
                'nombre': self.provincia_nombre(session),
                'interseccion': self.provincia_interseccion,
            },
            'fuente': self.fuente,
            'categoria': self.categoria,
            'centroide': {
                'lon': self.lon,
                'lat': self.lat
            },
            'geometria': shg.mapping(wkt.loads(session.scalar(
                self.geometria.ST_AsText(18))))
        }


class SettlementMixin(EntityMixin, InProvinceMixin, InNullableDepartmentMixin,
                      InNullableLocalGovernmentMixin):
    """Define atributos y métodos para modelos de entidades tomadas de la base
    BAHRA.

    Attributes:
        lon (float): Longitud del centroide de la entidad.
        lat (float): Latitud del centroide de la entidad.
        geometría (geoalchemy2.Geometry): Geometría de la entidad.

    """

    lon = Column(Float, nullable=False)
    lat = Column(Float, nullable=False)
    geometria = Column(Geometry('MULTIPOINT', srid=SRID), nullable=False)

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        return {
            'id': self.id,
            'nombre': self.nombre,
            'fuente': self.fuente,
            'provincia': {
                'id': self.provincia_id,
                'nombre': self.provincia_nombre(session)
            },
            'departamento': {
                'id': self.departamento_id,
                'nombre': self.departamento_nombre(session)
            },
            'gobierno_local': {
                'id': self.gobierno_local_id,
                'nombre': self.gobierno_local_nombre(session)
            },
            'localidad_censal': {
                'id': self.localidad_censal_id,
                'nombre': self.localidad_censal_nombre(session)
            },
            'categoria': self.categoria,
            'centroide': {
                'lon': self.lon,
                'lat': self.lat
            },
            'geometria': json.loads(session.scalar(
                self.geometria.ST_AsGeoJSON()))
        }


class Settlement(Base, SettlementMixin, InNullableCensusLocalityMixin):
    """Modelo utilizado para representar asentamientos. Los asentamientos son
    las entidades tomadas de la base BAHRA.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        _id_len (int): Longitud de los IDs.

    """

    __tablename__ = constants.SETTLEMENTS_ETL_TABLE
    _id_len = constants.SETTLEMENT_ID_LEN

    @validates('categoria')
    def validate_category(self, _key, category):
        """Valida el valor a utilizar como categoría del asentamiento.

        Args:
            _key (str): Campo de nombre ('categoria').
            value (str): Valor a establecer como categoría.

        Returns:
            str: Valor del campo validado.

        """
        if category not in list(constants.BAHRA_TYPES.values()):
            raise ValidationException(
                'El valor "{}" no es un tipo de asentamiento válido.'.format(
                    category))

        return category


class Locality(Base, SettlementMixin, InCensusLocalityMixin):
    """Modelo utilizado para representar localidades. Las localidades son
    entidades tomadas de la base BAHRA.

    Notar que todas las entidades de BAHRA son asentamientos, pero solo algunas
    son localidades.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        _id_len (int): Longitud de los IDs.

    """

    __tablename__ = constants.LOCALITIES_ETL_TABLE
    _id_len = constants.LOCALITY_ID_LEN
    geometria = Column(Geometry(geometry_type='GEOMETRY', srid=4326))

    @validates('categoria')
    def validate_category(self, _key, category):
        """Valida el valor a utilizar como categoría de la localidad.

        Args:
            _key (str): Campo de nombre ('categoria').
            value (str): Valor a establecer como categoría.

        Returns:
            str: Valor del campo validado.

        """
        if category not in constants.LOCALITY_TYPES:
            raise ValidationException(
                'El valor "{}" no es un tipo de localidad válido.'.format(
                    category))

        return category

    def to_dict_simple(self):
        """Retorna una representación parcial de la entidad como diccionario
        'dict'.

        Returns:
            dict: Datos de la entidad en forma de diccionario.

        """
        return {
            'id': self.id,
            'nombre': self.nombre,
        }

class CensusLocality(Base, EntityMixin, InProvinceMixin,
                     InNullableDepartmentMixin, InNullableLocalGovernmentMixin):
    """Modelo utilizado para representar localidades censales.

    Notar que las localidades censales no son lo mismo que las localidades
    (CensusLocality y Locality). Las localidades censales contienen varias
    localidades (one to many).

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        _id_len (int): Longitud de los IDs.
        lon (float): Longitud del centroide de la localidad censal.
        lat (float): Latitud del centroide de la localidad censal.
        funcion (str): Función administrativa de la localidad censal.
        geometría (geoalchemy2.Geometry): Geometría de la localidad censal.

    """

    __tablename__ = constants.CENSUS_LOCALITIES_ETL_TABLE
    _id_len = constants.CENSUS_LOCALITY_ID_LEN

    lon = Column(Float, nullable=False)
    lat = Column(Float, nullable=False)
    funcion = Column(String, nullable=True)
    geometria = Column(Geometry('MULTIPOLYGON', srid=SRID), nullable=False)

    asentamientos = get_relationship('Settlement')
    localidades = get_relationship('Locality')

    @validates('categoria')
    def validate_category(self, _key, category):
        """Valida el valor a utilizar como categoría de la localidad censal.

        Args:
            _key (str): Campo de nombre ('categoria').
            value (str): Valor a establecer como categoría.

        Returns:
            str: Valor del campo validado.

        """
        if category not in constants.CENSUS_LOCALITY_TYPES.values():
            raise ValidationException(
                'El valor "{}" no es un tipo de loc. censal válido.'.format(
                    category))

        return category

    @validates('funcion')
    def validate_administrative_function(self, _key, function):
        """Valida el valor a utilizar como función administrativa de la
        localidad censal.

        Args:
            _key (str): Campo de nombre ('funcion').
            value (str): Valor a establecer como función administrativa.

        Returns:
            str: Valor del campo validado.

        """
        if function not in constants.CENSUS_LOCALITY_ADMIN_FUNCTIONS.values():
            raise ValidationException(
                'Función de localidad censal inválida: {}'.format(function))

        return function

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        return {
            'id': self.id,
            'nombre': self.nombre,
            'fuente': self.fuente,
            'provincia': {
                'id': self.provincia_id,
                'nombre': self.provincia_nombre(session)
            },
            'departamento': {
                'id': self.departamento_id,
                'nombre': self.departamento_nombre(session)
            },
            'gobierno_local': {
                'id': self.gobierno_local_id,
                'nombre': self.gobierno_local_nombre(session)
            },
            'categoria': constants.BAHRA_TYPES[self.categoria],
            'funcion': self.funcion,
            'centroide': {
                'lon': self.lon,
                'lat': self.lat
            },
            'geometria': shg.mapping(wkt.loads(session.scalar(
                self.geometria.ST_AsText(18))))
        }


class Agglomerations(Base, EntityMixin):
    """Modelo utilizado para representar aglomerados.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        _id_len (int): Longitud de los IDs.
        lon (float): Longitud del centroide del aglomerado.
        lat (float): Latitud del centroide del aglomerado.
        geometría (geoalchemy2.Geometry): Geometría del aglomerado.

    """

    __tablename__ = constants.AGGLOMERATIONS_ETL_TABLE
    _id_len = constants.AGGLOMERATIONS_ID_LEN

    nombre_completo = Column(String, nullable=False)
    lon = Column(Float, nullable=False)
    lat = Column(Float, nullable=False)
    geometria = Column(Geometry('MULTIPOLYGON', srid=SRID), nullable=False)

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        return {
            'id': self.id,
            'nombre': self.nombre,
            'fuente': self.fuente,
            'centroide': {
                'lon': self.lon,
                'lat': self.lat
            },
            'geometria': shg.mapping(wkt.loads(session.scalar(
                self.geometria.ST_AsText(18))))
        }


class CensusTracts(Base, NamelessEntityMixin, InProvinceMixin, InDepartmentMixin):
    """Modelo utilizado para representar fracciones censales.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        _id_len (int): Longitud de los IDs.
        provincia_interseccion (float): Porcentaje del área de la provincia que
            ocupa la fracción censal (entre 0 y 1).
        lon (float): Longitud del centroide de la fracción censal.
        lat (float): Latitud del centroide de la fracción censal.
        geometría (geoalchemy2.Geometry): Geometría de la fracción censal.

    """

    __tablename__ = constants.CENSUS_TRACTS_ETL_TABLE
    _id_len = constants.CENSUS_TRACTS_ID_LEN

    provincia_interseccion = Column(Float, nullable=False)
    lon = Column(Float, nullable=False)
    lat = Column(Float, nullable=False)
    geometria = Column(Geometry('MULTIPOLYGON', srid=SRID), nullable=False)

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        return {
            'id': self.id,
            'fuente': self.fuente,
            'provincia': {
                'id': self.provincia_id,
                'nombre': self.provincia_nombre(session),
                'interseccion': self.provincia_interseccion,
            },
            'departamento': {
                'id': self.departamento_id,
                'nombre': self.departamento_nombre(session)
            },
            'centroide': {
                'lon': self.lon,
                'lat': self.lat
            },
            'geometria': json.loads(session.scalar(
                self.geometria.ST_AsGeoJSON()))
        }


class CensusBlocks(Base, NamelessEntityMixin, InProvinceMixin, InDepartmentMixin, InCensusTractsMixin):
    """Modelo utilizado para representar radios censales.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        _id_len (int): Longitud de los IDs.
        provincia_interseccion (float): Porcentaje del área de la provincia que
            ocupa el radio censal (entre 0 y 1).
        lon (float): Longitud del centroide del radio censal.
        lat (float): Latitud del centroide del radio censal.
        geometría (geoalchemy2.Geometry): Geometría del radio censal.

    """

    __tablename__ = constants.CENSUS_BLOCKS_ETL_TABLE
    _id_len = constants.CENSUS_BLOCKS_ID_LEN

    fraccion_censal_interseccion = Column(Float, nullable=False)
    lon = Column(Float, nullable=False)
    lat = Column(Float, nullable=False)
    categoria = Column(String, nullable=False)
    geometria = Column(Geometry('MULTIPOLYGON', srid=SRID), nullable=False)

    @validates('categoria')
    def validate_category(self, _key, category):
        """Valida el valor a utilizar como categoría del asentamiento.

        Args:
            _key (str): Campo de nombre ('categoria').
            value (str): Valor a establecer como categoría.

        Returns:
            str: Valor del campo validado.

        """
        if category not in list(constants.CENSUS_BLOCK_INDEC_TYPES.values()):
            raise ValidationException(
                'El valor "{}" no es un tipo de radio censal válido.'.format(
                    category))

        return category

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        return {
            'id': self.id,
            'fuente': self.fuente,
            'provincia': {
                'id': self.provincia_id,
                'nombre': self.provincia_nombre(session),
            },
            'departamento': {
                'id': self.departamento_id,
                'nombre': self.departamento_nombre(session)
            },
            'fraccion_censal': {
                'id': self.fraccion_censal_id,
                'interseccion': self.fraccion_censal_interseccion,
            },
            'centroide': {
                'lon': self.lon,
                'lat': self.lat
            },
            'categoria': self.categoria,
            'geometria': json.loads(session.scalar(
                self.geometria.ST_AsGeoJSON()))
        }


class DoorNumberedMixin:
    """Define atributos y funciones de entidades que contienen números de
    calle.

    Attributes:
        inicio_derecha (int): Valor del comienzo de alturas del lado derecho.
        fin_derecha (int): Valor del final de alturas del lado derecho.
        inicio_izquierda (int): Valor del comienzo de alturas del lado
            izquierdo.
        fin_izquierda (int): Valor del final de alturas del lado izquierdo.

    """

    inicio_derecha = Column(Integer, nullable=False)
    fin_derecha = Column(Integer, nullable=False)
    inicio_izquierda = Column(Integer, nullable=False)
    fin_izquierda = Column(Integer, nullable=False)

    def door_numbers_dict(self):
        """Retorna una representación de las alturas como diccionario 'dict'.

        Returns:
            dict: Alturas en forma de diccionario.

        """
        return {
            'inicio': {
                'derecha': self.inicio_derecha,
                'izquierda': self.inicio_izquierda
            },
            'fin': {
                'derecha': self.fin_derecha,
                'izquierda': self.fin_izquierda
            }
        }


class Street(Base, EntityMixin, InProvinceMixin, InDepartmentMixin,
             InCensusLocalityMixin, InNullableLocalityMixin, DoorNumberedMixin):
    """Modelo utilizado para representar calles.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        _id_len (int): Longitud de los IDs.
        geometría (geoalchemy2.Geometry): Geometría de la calle.

    """

    __tablename__ = constants.STREETS_ETL_TABLE
    _id_len = constants.STREET_ID_LEN

    geometria = Column(Geometry('MULTILINESTRING', srid=SRID), nullable=False)

    intersecciones_a = get_relationship('Intersection',
                                        foreign_keys='Intersection.calle_a_id')
    intersecciones_b = get_relationship('Intersection',
                                        foreign_keys='Intersection.calle_b_id')
    cuadras = get_relationship('StreetBlock')

    def to_dict_simple(self, session):
        """Retorna una representación parcial de la entidad como diccionario
        'dict'. No se incluyen las alturas y la geometría.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Datos de la entidad en forma de diccionario.

        """
        return {
            'id': self.id,
            'nombre': self.nombre,
            'fuente': self.fuente,
            'provincia': {
                'id': self.provincia_id,
                'nombre': self.provincia_nombre(session)
            },
            'departamento': {
                'id': self.departamento_id,
                'nombre': self.departamento_nombre(session)
            },
            'localidad_censal': {
                'id': self.localidad_censal_id,
                'nombre': self.localidad_censal_nombre(session)
            },
            'localidad': {
                "id": self.localidad_id,
                'nombre': self.localidad_nombre(session)
            },
            'categoria': self.categoria
        }

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        base = self.to_dict_simple(session)

        base['altura'] = self.door_numbers_dict()
        base['geometria'] = json.loads(session.scalar(
            self.geometria.ST_AsGeoJSON()))

        return base


class StreetBlock(Base, DoorNumberedMixin):
    """Modelo utilizado para representar cuadras de calles. Todas las cuadras
    forman parte de una calle.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        id (str): ID de la cuadra.
        calle_id (str): ID de la calle a la cual pertenece la cuadra.
        geometría (geoalchemy2.Geometry): Geometría de la cuadra.

    """

    __tablename__ = constants.STREET_BLOCKS_ETL_TABLE

    id = Column(String, primary_key=True)
    calle_id = Column(String, ForeignKey(constants.STREETS_ETL_TABLE + '.id',
                                         ondelete='cascade'),
                      nullable=False)
    geometria = Column(Geometry('MULTILINESTRING', srid=SRID), nullable=False)

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        street = session.query(Street).get(self.calle_id)

        return {
            'id': self.id,
            'calle': street.to_dict_simple(session),
            'altura': self.door_numbers_dict(),
            'geometria': json.loads(session.scalar(
                self.geometria.ST_AsGeoJSON()))
        }


class Intersection(Base):
    """Modelo utilizado para representar intersecciones de calles.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        id (str): ID de la intersección.
        calle_a_id (str): ID de la primera calle de la intersección.
        calle_b_id (str): ID de la segunda calle de la intersección.
        geometría (geoalchemy2.Geometry): Geometría de la cuadra.

    """

    __tablename__ = constants.INTERSECTIONS_ETL_TABLE

    id = Column(String, primary_key=True)
    calle_a_id = Column(String, ForeignKey(constants.STREETS_ETL_TABLE + '.id',
                                           ondelete='cascade'),
                        nullable=False)
    calle_b_id = Column(String, ForeignKey(constants.STREETS_ETL_TABLE + '.id',
                                           ondelete='cascade'),
                        nullable=False)
    geometria = Column(Geometry('POINT', srid=SRID), nullable=False)

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        street_a = session.query(Street).get(self.calle_a_id)
        street_a_dict = street_a.to_dict_simple(session)

        street_b = session.query(Street).get(self.calle_b_id)
        street_b_dict = street_b.to_dict_simple(session)

        return {
            'id': self.id,
            'calle_a': street_a_dict,
            'calle_b': street_b_dict,
            'geometria': json.loads(session.scalar(
                self.geometria.ST_AsGeoJSON()))
        }

class EducationalInstitution(Base, EntityMixin, InProvinceMixin, InDepartmentMixin):
    """Modelo utilizado para representar establecimientos educativos.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        _id_len (int): Longitud de los IDs.
        geometría (geoalchemy2.Geometry): Geometría del establecimiento educativo.

    """

    __tablename__ = constants.EDUCATIONAL_INSTITUTIONS_ETL_TABLE
    _id_len = constants.EDUCATIONAL_INSTITUTION_ID_LEN

    domicilio = Column(String, nullable=False)
    localidad = Column(String, nullable=True)
    gestion = Column(String, nullable=False)
    niveles = Column(String, nullable=False)
    lon = Column(Float, nullable=False)
    lat = Column(Float, nullable=False)
    geometria = Column(Geometry('MULTIPOINT', srid=SRID), nullable=False)

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        return {
            'id': self.id,
            'nombre': self.nombre,
            'fuente': self.fuente,
            'categoria': self.categoria,
            'domicilio': self.domicilio,
            'localidad': self.localidad,
            'gestion': self.gestion,
            'niveles': self.niveles,
            'centroide': {
                'lon': self.lon,
                'lat': self.lat
            },
            'geometria': json.loads(session.scalar(
                self.geometria.ST_AsGeoJSON())),
            'provincia': {
                'id': self.provincia_id,
                'nombre': self.provincia_nombre(session)
            },
            'departamento': {
                'id': self.departamento_id,
                'nombre': self.departamento_nombre(session)
            },
        }

class UniversityInstitution(Base, EntityMixin, InProvinceMixin, InDepartmentMixin):
    """Modelo utilizado para representar establecimientos educativos.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        _id_len (int): Longitud de los IDs.
        geometría (geoalchemy2.Geometry): Geometría del establecimiento educativo.

    """

    __tablename__ = constants.UNIVERSITY_INSTITUTIONS_ETL_TABLE
    _id_len = constants.UNIVERSITY_INSTITUTIONS_ID_LEN

    domicilio = Column(String, nullable=False)
    localidad = Column(String, nullable=True)
    gestion = Column(String, nullable=False)
    niveles = Column(String, nullable=False)
    universidad = Column(String, nullable=False)
    unidad_academica = Column(String, nullable=False)
    lon = Column(Float, nullable=False)
    lat = Column(Float, nullable=False)
    geometria = Column(Geometry('MULTIPOINT', srid=SRID), nullable=False)

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        return {
            'id': self.id,
            'nombre': self.nombre,
            'fuente': self.fuente,
            'categoria': self.categoria,
            'domicilio': self.domicilio,
            'localidad': self.localidad,
            'gestion': self.gestion,
            'niveles': self.niveles,
            'universidad': self.universidad,
            'unidad_academica': self.unidad_academica,
            'centroide': {
                'lon': self.lon,
                'lat': self.lat
            },
            'geometria': json.loads(session.scalar(
                self.geometria.ST_AsGeoJSON())),
            'provincia': {
                'id': self.provincia_id,
                'nombre': self.provincia_nombre(session)
            },
            'departamento': {
                'id': self.departamento_id,
                'nombre': self.departamento_nombre(session)
            },
        }

class HealthEstablishment(Base, EntityMixin, InProvinceMixin, InDepartmentMixin, InCensusLocalityMixin, InNullableLocalityMixin):
    """Modelo utilizado para representar establecimientos educativos.

    Attributes:
        __tablename__ (str): Nombre de la tabla.
        _id_len (int): Longitud de los IDs.
        geometría (geoalchemy2.Geometry): Geometría del establecimiento educativo.

    """

    __tablename__ = constants.HEALTH_ESTABLISHMENTS_ETL_TABLE
    _id_len = constants.HEALTH_ESTABLISHMENTS_ID_LEN

    gestion = Column(String, nullable=False)
    tipologia_sigla = Column(String, nullable=True)
    tipologia_nombre = Column(String, nullable=False)
    domicilio = Column(String, nullable=False)
    lon = Column(Float, nullable=False)
    lat = Column(Float, nullable=False)
    geometria = Column(Geometry('MULTIPOINT', srid=SRID), nullable=False)

    def to_dict(self, session):
        """Retorna una representación de la entidad como diccionario 'dict'.
        Los campos compuestos (que contienen varios valores) se representan
        también como diccionarios de varios valores. El resultado puede ser
        utilizado para serializar fácilmente la entidad a formatos como JSON.

        Args:
            session (sqlalchemy.orm.session.Session): Sesión de base de datos.

        Returns:
            dict: Entidad en forma de diccionario.

        """
        return {
            'id': self.id,
            'nombre': self.nombre,
            'fuente': self.fuente,
            'categoria': self.categoria,
            'gestion': self.gestion,
            'tipologia_sigla': self.tipologia_sigla,
            'tipologia_nombre': self.tipologia_nombre,
            'domicilio': self.domicilio,
            'centroide': {
                'lon': self.lon,
                'lat': self.lat
            },
            'geometria': json.loads(session.scalar(
                self.geometria.ST_AsGeoJSON())),
            'provincia': {
                'id': self.provincia_id,
                'nombre': self.provincia_nombre(session)
            },
            'departamento': {
                'id': self.departamento_id,
                'nombre': self.departamento_nombre(session)
            },
            'localidad_censal': {
                'id': self.localidad_censal_id,
                'nombre': self.localidad_censal_nombre(session)
            },
            'localidad': {
                "id": self.localidad_id,
                'nombre': self.localidad_nombre(session)
            },
        }