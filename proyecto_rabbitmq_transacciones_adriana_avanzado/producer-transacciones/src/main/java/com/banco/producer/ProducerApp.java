
package com.banco.producer;

import com.rabbitmq.client.*;
import java.util.HashMap;
import java.util.Map;
import java.net.URI;
import java.net.http.*;
import com.fasterxml.jackson.databind.*;

public class ProducerApp {

    private static final String API_URL =
    "https://hly784ig9d.execute-api.us-east-1.amazonaws.com/default/transacciones";

    public static void main(String[] args) throws Exception {

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        Map<String,Object> argsQueue = new HashMap<>();
        argsQueue.put("x-max-priority",10);

        channel.queueDeclare("BANRURAL",true,false,false,argsQueue);
        channel.queueDeclare("BAC",true,false,false,argsQueue);
        channel.queueDeclare("G&T",true,false,false,argsQueue);
        channel.queueDeclare("cola_rechazados",true,false,false,null);
        channel.queueDeclare("cola_errores",true,false,false,null);

        HttpClient client = HttpClient.newHttpClient();

        HttpRequest request = HttpRequest.newBuilder()
        .uri(URI.create(API_URL))
        .GET()
        .build();

        HttpResponse<String> response =
        client.send(request,HttpResponse.BodyHandlers.ofString());

        ObjectMapper mapper = new ObjectMapper();
        JsonNode root = mapper.readTree(response.body());

        for(JsonNode t : root.get("transacciones")){

            String banco = t.get("bancoDestino").asText();
            double monto = t.get("monto").asDouble();
            String id = t.get("idTransaccion").asText();

            String cola;
            int prioridad;

            if(monto > 4000){
                cola = "cola_rechazados";
                System.out.println("ID: "+id+" | Monto: "+monto+" | Estado: RECHAZADA");
                channel.basicPublish("",cola,null,t.toString().getBytes());
                continue;
            }

            if(monto > 3000){
                prioridad = 8;
                System.out.println("PRIORIDAD ALTA");
            }else{
                prioridad = 3;
                System.out.println("PRIORIDAD NORMAL");
            }

            cola = banco;

            AMQP.BasicProperties props =
            new AMQP.BasicProperties.Builder()
            .priority(prioridad)
            .build();

            channel.basicPublish("",cola,props,t.toString().getBytes());

            System.out.println("ID: "+id+" | Monto: "+monto+" | Estado: ACEPTADA");
            System.out.println("Enviado a cola: "+cola+" con prioridad "+prioridad);
        }

        channel.close();
        connection.close();
    }
}
