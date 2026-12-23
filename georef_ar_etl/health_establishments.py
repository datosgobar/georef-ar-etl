from geoalchemy2.shape import from_shape
from shapely import Point

from .exceptions import ValidationException
from .loaders import CompositeStepCreateFile, CompositeStepCopyFile
from .process import Process
from .models import Province, Department, HealthEstablishment, Locality, CensusLocality
from . import extractors, loaders, utils, constants, transformers, patch


def create_process(config):

    return Process(constants.HEALTH_ESTABLISHMENTS, [
        utils.CheckDependenciesStep([Province, Department]),
        extractors.DownloadURLStep(
            constants.HEALTH_ESTABLISHMENTS + '.csv',
            config.get('etl', 'health_establishments_url'),
            constants.HEALTH_ESTABLISHMENTS
        ),
        loaders.Ogr2ogrStep(
            table_name=constants.HEALTH_ESTABLISHMENTS_TMP_TABLE, geom_type='Point',
            env={'SHAPE_ENCODING': 'ISO-8859-1'}
        ),
        utils.ValidateTableSchemaStep({
            'ogc_fid': 'integer',
            'establecimiento_id': 'varchar',
            'establecimiento_nombre': 'varchar',
            'localidad_id': 'varchar',
            'localidad_nombre': 'varchar',
            'cuit': 'varchar',
            'provincia_id': 'varchar',
            'provincia_nombre': 'varchar',
            'departamento_id': 'varchar',
            'departamento_nombre': 'varchar',
            'codloc': 'varchar',
            'codent': 'varchar',
            'origen_financiamiento': 'varchar',
            'tipologia_id': 'varchar',
            'tipologia_sigla': 'varchar',
            'tipologia_nombre': 'varchar',
            'categoria_tipologia': 'varchar',
            'cp': 'varchar',
            'sitio_web': 'varchar',
            'domicilio': 'varchar',
            'latitud': 'varchar',
            'longitud': 'varchar',
            'geom': 'geometry',
        }),
        HealthEstablishmentsExtractionStep(),
        utils.ValidateTableSizeStep(
            target_size=config.getint('etl', 'health_establishments_target_size'),
            op='ge'),
        CompositeStepCreateFile(HealthEstablishment, 'health_establishments', config),
        CompositeStepCopyFile('health_establishments', config),
    ])

class HealthEstablishmentsExtractionStep(transformers.EntitiesExtractionStep):

    def __init__(self):
        super().__init__('health_establishments_extraction', HealthEstablishment,
                         entity_class_pkey='id',
                         tmp_entity_class_pkey='establecimiento_id')

    def _patch_tmp_entities(self, tmp_entities, ctx):
        patch.delete(tmp_entities, ctx, latitud='')
        patch.delete(tmp_entities, ctx, longitud='')

    def _run_internal(self, tmp_entity, ctx):
        return super()._run_internal(tmp_entity, ctx)

    def _process_entity(self, establishment, cached_session, ctx):

        establishment_id = establishment.establecimiento_id
        nombre = establishment.establecimiento_nombre
        fuente = "REFES"
        categoria = establishment.categoria_tipologia
        gestion = establishment.origen_financiamiento
        tipologia_sigla = establishment.tipologia_sigla
        tipologia_nombre = establishment.tipologia_nombre
        domicilio = establishment.domicilio

        try:
            lat = establishment.latitud
            lon = establishment.longitud
            geom = from_shape(Point(lon, lat), srid=4326)
        except Exception:
            raise ValidationException(
                'No se pudo obtener la geometría del establecimiento con ID {}'.format(establishment_id)
            )

        localidad_id = establishment.localidad_id
        prov_id = localidad_id[:constants.PROVINCE_ID_LEN]
        dept_id = localidad_id[:constants.DEPARTMENT_ID_LEN]
        census_loc_id = localidad_id[:constants.CENSUS_LOCALITY_ID_LEN]

        # TODO: Revisar validaciones y parches a aplicar

        province = cached_session.query(Province).get(prov_id)
        if not province:
            raise ValidationException(
                'No existe la provincia con ID {}'.format(prov_id))

        department = cached_session.query(Department).get(dept_id)
        if not department:
            raise ValidationException(
                'No existe el departamento con ID {}'.format(dept_id))

        census_locality = cached_session.query(CensusLocality).get(
            census_loc_id)
        if not census_locality:
            raise ValidationException(
                'No existe la localidad censal con ID {}'.format(
                    census_loc_id))

        # Se busca la localidad informada por ID (Se podría mejorar la validación de este campo)
        locality = cached_session.query(Locality).get(localidad_id)
        loc_id = locality.id if locality else None

        return HealthEstablishment(
            id=establishment_id,
            nombre=nombre,

            provincia_id=province.id,
            departamento_id=department.id,
            localidad_censal_id=census_locality.id,
            localidad_id=loc_id,

            gestion=gestion,
            tipologia_sigla=tipologia_sigla,
            tipologia_nombre=tipologia_nombre,
            domicilio=domicilio,
            lon=lon,
            lat=lat,

            fuente=fuente,
            categoria=categoria,

            geometria=geom,
        )