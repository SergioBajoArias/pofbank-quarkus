package com.sergio.pofbank.config;

import com.sergio.pofbank.model.Alert;
import com.sergio.pofbank.model.Quote;
import com.sergio.pofbank.model.Rule;
import io.quarkus.runtime.annotations.RegisterForReflection;

@RegisterForReflection(targets = {
        Rule.class,
        Quote.class,
        Alert.class
})
public class ReflectionConfig {
}
