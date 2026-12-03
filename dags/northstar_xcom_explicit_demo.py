from airflow.sdk import dag,task,get_current_context

@dag(
    dag_id='northstar_xcom_explicit_demo',
    schedule=None,
    catchup=False,
)
def northstar_xcom_explicit_demo():
    @task
    def validate_orders_delivery():
        context = get_current_context()
        dag_run = context['dag_run']
        ti = context['ti']
        ti.xcom_push(
            key='manifest_ref',
            value ='retail/control/orders/manifest.json'
        )
        ti.xcom_push(
                    key='record_count',
                    value =1500
                )
        ti.xcom_push(
                    key='validation_status',
                    value ='VALID'
                )
        ti.xcom_push(
                            key='current_run_id',
                            value = dag_run.run_id
                        )
        

    @task
    def submit_glue_transformation():
        context = get_current_context()
        ti = context['ti']
        manifest_ref = ti.xcom_pull(
            task_ids='validate_orders_delivery',
            key='manifest_ref'
            )
        record_count = ti.xcom_pull(
                    task_ids='validate_orders_delivery',
                    key='record_count'
                    )
        current_run_id = ti.xcom_pull(
                            task_ids='validate_orders_delivery',
                            key='current_run_id'
                            )
        ti.xcom_push(
                            key='glue_run_id',
                            value ='jr_northstar_001'
                        )
        ti.xcom_push(
                            key='curated_prefix',
                            value ='retail/curated/orders'
                        )
        print("manifest_ref: ", manifest_ref)
        print("record_count: ", record_count)
        print("current_run_id: ", current_run_id)

    @task
    def verify_athena_results():
        context = get_current_context()
        ti = context['ti']
        glue_run_id = ti.xcom_pull(
                    task_ids='submit_glue_transformation',
                    key='glue_run_id'
                    )
        curated_prefix = ti.xcom_pull(
                    task_ids='submit_glue_transformation',
                    key='curated_prefix'
                    )

        
        print("glue_run_id: ", glue_run_id)
        print("curated_prefix: ", curated_prefix)
    validate_orders_delivery() >> submit_glue_transformation() >> verify_athena_results()

northstar_xcom_explicit_demo()